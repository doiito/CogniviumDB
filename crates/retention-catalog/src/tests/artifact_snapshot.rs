use super::*;
use crate::artifact_snapshot::pin::Cell;
use cognivium_common::Deadline;
use std::time::Duration;

fn catalog() -> (SharedMemoryBudget, RetentionCatalog) {
    let parent = SharedMemoryBudget::new(2 * 1024 * 1024);
    let catalog = RetentionCatalog::with_memory(&parent).unwrap();
    (parent, catalog)
}
fn capture(catalog: &RetentionCatalog, parent: &SharedMemoryBudget) -> RetentionArtifactSnapshot {
    catalog
        .capture_artifact_snapshot(parent, Deadline::unbounded())
        .unwrap()
}
fn encrypted(mut record: RetentionGenerationRecord) -> RetentionGenerationRecord {
    record.artifact.as_mut().unwrap().encryption = Some(Box::new(RetentionArtifactEncryption {
        format_version: 2,
        encrypted_manifest_digest: Digest::blake3(b"physical"),
    }));
    record
}

#[test]
fn compact_snapshot_captures_all_bound_lifecycles_without_copying_maximum_config() {
    let (parent, catalog) = catalog();
    catalog.publish_ready(encrypted(ready(1, 10, 10))).unwrap();
    catalog
        .activate(Generation(1), None, CommitSeq(11), CommitSeq(11))
        .unwrap();
    catalog.publish_ready(ready(2, 12, 12)).unwrap();
    catalog
        .activate(
            Generation(2),
            Some(Generation(1)),
            CommitSeq(13),
            CommitSeq(13),
        )
        .unwrap();
    catalog.publish_ready(ready(3, 14, 14)).unwrap();
    catalog.mark_failed(Generation(3), "IO").unwrap();
    let mut maximum = ready(4, 15, 15);
    maximum.provider_config = vec![b'x'; MAX_RETENTION_PROVIDER_CONFIG_BYTES];
    maximum.descriptor.config_digest = Digest::blake3(&maximum.provider_config);
    catalog.publish_ready(maximum.clone()).unwrap();
    catalog.register(building(5, 16)).unwrap();
    catalog.register(building(6, 16)).unwrap();
    catalog.mark_failed(Generation(6), "IO").unwrap();
    catalog.publish_ready(ready(7, 16, 16)).unwrap();
    catalog.mark_failed(Generation(7), "IO").unwrap();
    catalog
        .discard_failed(&[Generation(7)], CommitSeq(17))
        .unwrap();
    let records = catalog.records().unwrap();
    let summary = catalog.summary().unwrap();
    let before = parent.usage().used;
    let snapshot = capture(&catalog, &parent);
    assert_eq!(snapshot.bindings().len(), 4);
    assert!(parent.usage().used - before < 16 * 1024);
    assert_eq!(
        snapshot
            .bindings()
            .iter()
            .map(|b| b.lifecycle())
            .collect::<Vec<_>>(),
        [
            RetentionLifecycleState::Retired,
            RetentionLifecycleState::Active,
            RetentionLifecycleState::Failed,
            RetentionLifecycleState::Ready,
        ]
    );
    let row = &snapshot.bindings()[3];
    assert_eq!(row.generation(), Generation(4));
    assert_eq!(row.provider(), &maximum.descriptor.provider);
    assert_eq!(row.format(), maximum.descriptor.format);
    assert_eq!(
        row.descriptor_digest(),
        &maximum.descriptor.canonical_digest()
    );
    assert_eq!(row.config_digest(), &maximum.descriptor.config_digest);
    assert_eq!(row.target_seq(), maximum.target_seq);
    assert_eq!(row.watermark(), maximum.watermark);
    assert_eq!(row.total_bytes(), 4096);
    assert_eq!(
        snapshot.bindings()[0].encryption().unwrap().format_version,
        2
    );
    assert_eq!(catalog.records().unwrap(), records);
    assert_eq!(catalog.summary().unwrap(), summary);
    drop(snapshot);
    assert_eq!(parent.usage().used, before + 4 * Cell::charge());
    drop(catalog);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn clones_independent_captures_and_original_owner_hold_until_the_last_release() {
    let (parent, catalog) = catalog();
    catalog.publish_ready(ready(1, 10, 10)).unwrap();
    let snapshot = capture(&catalog, &parent);
    let used = parent.usage().used;
    let clone = snapshot.clone();
    assert_eq!(parent.usage().used, used);
    let independent = capture(&catalog, &parent);
    assert!(parent.usage().used > used);
    let foreign = RetentionCatalog::with_memory(&parent).unwrap();
    assert_eq!(
        snapshot.require_owner(&foreign).unwrap_err().code,
        "RETENTION_ARTIFACT_SNAPSHOT_OWNER"
    );
    snapshot.require_owner(&catalog).unwrap();
    catalog.mark_failed(Generation(1), "IO").unwrap();
    drop(snapshot);
    drop(clone);
    assert_eq!(
        catalog
            .discard_failed(&[Generation(1)], CommitSeq(11))
            .unwrap_err()
            .code,
        "RETENTION_ARTIFACT_SNAPSHOT_BUSY"
    );
    drop(independent);
    catalog
        .discard_failed(&[Generation(1)], CommitSeq(11))
        .unwrap();
    let before = parent.usage().used;
    let empty = capture(&catalog, &SharedMemoryBudget::new(4096));
    assert!(empty.bindings().is_empty());
    empty.require_owner(&catalog).unwrap();
    assert_eq!(parent.usage().used, before);
    drop(empty);
    drop(foreign);
    drop(catalog);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn original_account_exact_short_ancestor_and_deadline_failures_refund_without_cache_installation() {
    let (parent, catalog) = catalog();
    catalog.publish_ready(ready(1, 10, 10)).unwrap();
    catalog.publish_ready(ready(2, 12, 12)).unwrap();
    let before = parent.usage().used;
    for sponsor in [
        SharedMemoryBudget::new(parent.usage().limit),
        parent.child(parent.usage().limit),
    ] {
        assert_eq!(
            catalog
                .capture_artifact_snapshot(&sponsor, Deadline::unbounded())
                .unwrap_err()
                .code,
            "RETENTION_ARTIFACT_SNAPSHOT_PARENT"
        );
        assert_eq!(sponsor.usage().used, 0);
    }
    assert!(
        catalog
            .capture_artifact_snapshot(&parent, Deadline::after(Duration::ZERO))
            .is_err()
    );
    assert_eq!(parent.usage().used, before);
    // Derive actual retained charge, then distinguish permanent cell caching.
    let snapshot = capture(&catalog, &parent);
    let snapshot_bytes = parent.usage().used - before - 2 * Cell::charge();
    drop(snapshot);
    let warm = parent.usage().used;
    for short in [0, 1] {
        let hold = parent
            .reserve(parent.usage().limit - warm - snapshot_bytes - 128 + short)
            .unwrap();
        let outcome = catalog.capture_artifact_snapshot(&parent, Deadline::unbounded());
        if short == 0 {
            drop(outcome.unwrap());
        } else {
            assert!(outcome.is_err());
        }
        assert_eq!(parent.usage().used, warm + hold.bytes());
        drop(hold);
    }
    // A cold second Catalog must not keep the first new cell if the second
    // cell cannot be admitted. Its record/summary and fee remain unchanged.
    let cold = RetentionCatalog::with_memory(&parent).unwrap();
    cold.publish_ready(ready(1, 10, 10)).unwrap();
    cold.publish_ready(ready(2, 12, 12)).unwrap();
    let cold_before = parent.usage().used;
    let hold = parent
        .reserve(parent.usage().limit - cold_before - snapshot_bytes - 128 - 2 * Cell::charge() + 1)
        .unwrap();
    assert!(
        cold.capture_artifact_snapshot(&parent, Deadline::unbounded())
            .is_err()
    );
    assert_eq!(parent.usage().used, cold_before + hold.bytes());
    assert!(
        cold.state
            .read()
            .unwrap()
            .entries
            .values()
            .all(|r| r.artifact_pin.is_none())
    );
    drop(hold);
    drop(cold);
    // An ancestor also cannot sponsor a nonempty Catalog's lease.
    let child = parent.child(parent.usage().limit);
    let nested = RetentionCatalog::with_memory(&child).unwrap();
    nested.publish_ready(ready(1, 10, 10)).unwrap();
    assert_eq!(
        nested
            .capture_artifact_snapshot(&parent, Deadline::unbounded())
            .unwrap_err()
            .code,
        "RETENTION_ARTIFACT_SNAPSHOT_PARENT"
    );
    drop(nested);
    drop(catalog);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn whole_batch_reclaim_and_discard_recheck_a_pin_acquired_after_preparation() {
    let (parent, catalog) = catalog();
    catalog.register(building(1, 10)).unwrap();
    catalog.publish_ready(ready(2, 12, 12)).unwrap();
    let snapshot = capture(&catalog, &parent); // only the later member is pinned
    let first = ready(1, 10, 10);
    catalog
        .mark_ready(Generation(1), first.watermark, first.artifact.unwrap())
        .unwrap();
    catalog
        .activate(Generation(1), None, CommitSeq(11), CommitSeq(11))
        .unwrap();
    catalog
        .activate(
            Generation(2),
            Some(Generation(1)),
            CommitSeq(13),
            CommitSeq(13),
        )
        .unwrap();
    catalog.publish_ready(ready(3, 14, 14)).unwrap();
    catalog
        .activate(
            Generation(3),
            Some(Generation(2)),
            CommitSeq(15),
            CommitSeq(15),
        )
        .unwrap();
    let rows = catalog.records().unwrap();
    let summary = catalog.summary().unwrap();
    let generations = [Generation(1), Generation(2)];
    assert_eq!(
        catalog
            .reclaim(&generations, CommitSeq(16))
            .unwrap_err()
            .code,
        "RETENTION_ARTIFACT_SNAPSHOT_BUSY"
    );
    assert!(
        catalog
            .prepare_reclamation(&generations, CommitSeq(16))
            .is_err()
    );
    assert_eq!(catalog.records().unwrap(), rows);
    assert_eq!(catalog.summary().unwrap(), summary);
    drop(snapshot);
    let prepared = catalog
        .prepare_reclamation(&generations, CommitSeq(16))
        .unwrap();
    let snapshot = capture(&catalog, &parent);
    assert!(catalog.validate_reclamation(&prepared).is_err());
    assert!(catalog.reclaim(&generations, CommitSeq(16)).is_err());
    drop(snapshot);
    catalog.reclaim(&generations, CommitSeq(16)).unwrap();

    let (_, failed) = self::catalog();
    // An unbound Failed first member remains unchanged when a bound second
    // member carries a snapshot across its same-binding Failed replacement.
    failed.register(building(1, 10)).unwrap();
    failed.mark_failed(Generation(1), "IO").unwrap();
    failed.publish_ready(ready(2, 10, 10)).unwrap();
    let sponsor = failed.original_parent.clone();
    let snapshot = capture(&failed, &sponsor);
    let mutation = failed.prepare_failed(Generation(2), "IO").unwrap();
    failed.validate_prepared(&mutation).unwrap();
    failed.apply_prepared(mutation).unwrap();
    let rows = failed.records().unwrap();
    let summary = failed.summary().unwrap();
    assert!(failed.discard_failed(&generations, CommitSeq(11)).is_err());
    assert!(
        failed
            .prepare_failed_discard(&generations, CommitSeq(11))
            .is_err()
    );
    assert_eq!(failed.records().unwrap(), rows);
    assert_eq!(failed.summary().unwrap(), summary);
    drop(snapshot);
    let prepared = failed
        .prepare_failed_discard(&generations, CommitSeq(11))
        .unwrap();
    let snapshot = capture(&failed, &sponsor);
    assert!(failed.validate_failed_discard(&prepared).is_err());
    drop(snapshot);
    failed.discard_failed(&generations, CommitSeq(11)).unwrap();
}

#[test]
fn final_cross_thread_drop_never_takes_catalog_lock_and_old_metadata_stays_immutable() {
    let (parent, catalog) = catalog();
    catalog.publish_ready(ready(1, 10, 10)).unwrap();
    let snapshot = capture(&catalog, &parent);
    catalog
        .activate(Generation(1), None, CommitSeq(11), CommitSeq(11))
        .unwrap();
    catalog.publish_ready(ready(2, 12, 12)).unwrap();
    assert_eq!(
        snapshot.bindings()[0].lifecycle(),
        RetentionLifecycleState::Ready
    );
    assert_eq!(snapshot.bindings()[0].watermark().delta_seq, CommitSeq(10));
    let guard = catalog.state.write().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        drop(snapshot);
        tx.send(()).unwrap();
    });
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    drop(guard);
    worker.join().unwrap();
    let snapshot = capture(&catalog, &parent);
    drop(catalog);
    assert!(!snapshot.bindings().is_empty());
    assert!(parent.usage().used > 0);
    drop(snapshot);
    assert_eq!(parent.usage().used, 0);
}
