use super::*;
use cognivium_common::Deadline;
use std::mem::size_of;

fn activation(previous: Option<u64>, current: u64, seq: u64) -> RetentionActivation {
    RetentionActivation {
        previous: previous.map(Generation),
        current: Generation(current),
        commit_seq: CommitSeq(seq),
        verified_through: CommitSeq(seq),
    }
}

fn setup(parent: &SharedMemoryBudget) -> RetentionCatalog {
    let catalog = RetentionCatalog::with_memory(parent).unwrap();
    for n in 1..=2 {
        let mut record = ready(n, 10, 10);
        record.provider_config = vec![b'x'; MAX_RETENTION_PROVIDER_CONFIG_BYTES];
        record.descriptor.config_digest = Digest::blake3(&record.provider_config);
        catalog.publish_ready(record).unwrap();
    }
    catalog
}

#[test]
fn actual_none_some_and_rollback_preserve_maximum_configs_artifacts_and_original_pins() {
    let parent = SharedMemoryBudget::new(4 * 1024 * 1024);
    let catalog = setup(&parent);
    let snapshot = catalog
        .capture_artifact_snapshot(&parent, Deadline::unbounded())
        .unwrap();
    let addresses = || {
        let state = catalog.read().unwrap();
        state
            .entries
            .values()
            .map(|entry| {
                (
                    entry.provider_config.as_ptr(),
                    Arc::as_ptr(entry.artifact_pin.as_ref().unwrap()),
                )
            })
            .collect::<Vec<_>>()
    };
    let original_addresses = addresses();
    let original = catalog.records().unwrap();
    let baseline = parent.usage().used;
    for (requested, rollback) in [
        (activation(None, 1, 11), false),
        (activation(Some(1), 2, 12), false),
        (activation(Some(2), 1, 13), true),
    ] {
        let revision = catalog.summary().unwrap().revision;
        let prepared = if rollback {
            catalog.prepare_rollback(&requested)
        } else {
            catalog.prepare_activate(&requested)
        }
        .unwrap();
        assert_eq!(
            parent.usage().used,
            baseline + size_of::<PreparedRetentionCatalogSwitch>()
        );
        let held = parent.reserve(parent.available_bytes()).unwrap();
        catalog.validate_prepared_switch(&prepared).unwrap();
        assert_eq!(catalog.apply_prepared_switch(prepared).unwrap(), requested);
        assert_eq!(catalog.summary().unwrap().revision, revision + 1);
        assert_eq!(addresses(), original_addresses);
        snapshot.require_owner(&catalog).unwrap();
        let records = catalog.records().unwrap();
        for (after, before) in records.iter().zip(&original) {
            assert_eq!(after.provider_config, before.provider_config);
            assert_eq!(after.artifact, before.artifact);
        }
        let active = catalog.active().unwrap().unwrap();
        assert_eq!(active.descriptor.generation, requested.current);
        assert_eq!(active.activated_at, Some(requested.commit_seq));
        assert_eq!(active.watermark.delta_seq, requested.verified_through);
        if let Some(previous) = requested.previous {
            let old = catalog.get(previous).unwrap().unwrap();
            assert_eq!(old.state, RetentionLifecycleState::Retired);
            assert_eq!(old.retired_at, Some(requested.commit_seq));
        }
        drop(held);
        assert_eq!(parent.usage().used, baseline);
    }
    drop(snapshot);
    drop(catalog);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn exact_fee_and_one_byte_short_share_the_original_ancestor_and_refund_on_cancel() {
    for short in [0, 1] {
        let ancestor = SharedMemoryBudget::new(4 * 1024 * 1024);
        let parent = ancestor.child(ancestor.usage().limit);
        let sibling = ancestor.child(ancestor.usage().limit);
        let catalog = setup(&parent);
        let records = catalog.records().unwrap();
        let summary = catalog.summary().unwrap();
        let before = ancestor.usage().used;
        let charge = size_of::<PreparedRetentionCatalogSwitch>();
        let held = sibling
            .reserve(ancestor.available_bytes() - charge + short)
            .unwrap();
        let available = ancestor.available_bytes();
        let result = catalog.prepare_activate(&activation(None, 1, 11));
        if short == 1 {
            assert_eq!(result.unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
            assert_eq!(ancestor.available_bytes(), available);
        } else {
            let prepared = result.unwrap();
            assert_eq!(ancestor.available_bytes(), 0);
            catalog.validate_prepared_switch(&prepared).unwrap();
            drop(prepared);
            assert_eq!(ancestor.available_bytes(), charge);
        }
        assert_eq!(catalog.records().unwrap(), records);
        assert_eq!(catalog.summary().unwrap(), summary);
        drop(held);
        assert_eq!(ancestor.usage().used, before);
        drop(catalog);
        assert_eq!(ancestor.usage().used, 0);
    }
}

#[test]
fn identical_history_and_shared_account_cannot_substitute_catalog_allocation() {
    let parent = SharedMemoryBudget::new(4 * 1024 * 1024);
    let original = setup(&parent);
    let foreign = setup(&parent);
    assert_eq!(original.records().unwrap(), foreign.records().unwrap());
    let before = parent.usage().used;
    let requested = activation(None, 1, 11);
    let prepared = original.prepare_activate(&requested).unwrap();
    assert_eq!(
        foreign
            .validate_prepared_switch(&prepared)
            .unwrap_err()
            .code,
        "RETENTION_CATALOG_PREPARED_STALE"
    );
    assert_eq!(
        foreign.apply_prepared_switch(prepared).unwrap_err().code,
        "RETENTION_CATALOG_PREPARED_STALE"
    );
    assert_eq!(parent.usage().used, before);
    assert!(original.active().unwrap().is_none());
    assert!(foreign.active().unwrap().is_none());
    original
        .apply_prepared_switch(original.prepare_activate(&requested).unwrap())
        .unwrap();
    assert!(foreign.active().unwrap().is_none());
}

#[test]
fn revision_and_policy_changes_refuse_without_partial_mutation_or_fee_recharge() {
    for policy in [false, true] {
        let parent = SharedMemoryBudget::new(4 * 1024 * 1024);
        let mut catalog = setup(&parent);
        let prepared = catalog.prepare_activate(&activation(None, 1, 11)).unwrap();
        if policy {
            let mut limits = catalog.limits();
            limits.maximum_history_generations += 1;
            catalog.set_limits(limits).unwrap();
        } else {
            catalog.register(building(3, 10)).unwrap();
        }
        let records = catalog.records().unwrap();
        let summary = catalog.summary().unwrap();
        let used = parent.usage().used;
        let held = parent.reserve(parent.available_bytes()).unwrap();
        assert_eq!(
            catalog
                .validate_prepared_switch(&prepared)
                .unwrap_err()
                .code,
            "RETENTION_CATALOG_PREPARED_STALE"
        );
        assert_eq!(
            catalog.apply_prepared_switch(prepared).unwrap_err().code,
            "RETENTION_CATALOG_PREPARED_STALE"
        );
        assert_eq!(catalog.records().unwrap(), records);
        assert_eq!(catalog.summary().unwrap(), summary);
        drop(held);
        assert_eq!(
            parent.usage().used,
            used - size_of::<PreparedRetentionCatalogSwitch>()
        );
    }
}

#[test]
fn exact_activation_fields_and_operation_kind_are_bound_before_consumption() {
    let parent = SharedMemoryBudget::new(4 * 1024 * 1024);
    let catalog = setup(&parent);
    let requested = activation(None, 1, 11);
    let prepared = catalog.prepare_activate(&requested).unwrap();
    assert!(prepared.matches_activate(&requested));
    assert!(!prepared.matches_rollback(&requested));
    for field in 0..4 {
        let mut changed = requested.clone();
        match field {
            0 => changed.previous = Some(Generation(2)),
            1 => changed.current = Generation(2),
            2 => changed.commit_seq = CommitSeq(12),
            _ => changed.verified_through = CommitSeq(12),
        }
        assert!(!prepared.matches_activate(&changed), "field {field}");
    }
    drop(prepared);
    catalog
        .activate(Generation(1), None, CommitSeq(11), CommitSeq(11))
        .unwrap();
    catalog
        .activate(
            Generation(2),
            Some(Generation(1)),
            CommitSeq(12),
            CommitSeq(12),
        )
        .unwrap();
    let requested = activation(Some(2), 1, 13);
    let prepared = catalog.prepare_rollback(&requested).unwrap();
    assert!(prepared.matches_rollback(&requested));
    assert!(!prepared.matches_activate(&requested));
    let summary = catalog.summary().unwrap();
    let records = catalog.records().unwrap();
    let used = parent.usage().used;
    for invalid in [
        activation(None, 1, 13),
        activation(Some(1), 1, 13),
        activation(Some(2), 1, 0),
        activation(Some(2), 2, 13),
    ] {
        assert!(catalog.prepare_rollback(&invalid).is_err());
        assert_eq!(catalog.records().unwrap(), records);
        assert_eq!(catalog.summary().unwrap(), summary);
        assert_eq!(parent.usage().used, used);
    }
}

#[test]
fn independent_same_revision_contenders_have_one_atomic_winner() {
    let parent = SharedMemoryBudget::new(4 * 1024 * 1024);
    let catalog = setup(&parent);
    let baseline = parent.usage().used;
    let first = catalog.prepare_activate(&activation(None, 1, 11)).unwrap();
    let second = catalog.prepare_activate(&activation(None, 2, 11)).unwrap();
    let barrier = std::sync::Barrier::new(2);
    let results = std::thread::scope(|scope| {
        let a = scope.spawn(|| {
            barrier.wait();
            catalog.apply_prepared_switch(first)
        });
        let b = scope.spawn(|| {
            barrier.wait();
            catalog.apply_prepared_switch(second)
        });
        [a.join().unwrap(), b.join().unwrap()]
    });
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter_map(|r| r.as_ref().err())
            .next()
            .unwrap()
            .code,
        "RETENTION_CATALOG_PREPARED_STALE"
    );
    let summary = catalog.summary().unwrap();
    assert_eq!(summary.revision, 3);
    assert_eq!(summary.counts.active, 1);
    assert_eq!(summary.counts.ready, 1);
    assert_eq!(summary.counts.retired, 0);
    assert_eq!(parent.usage().used, baseline);
}

#[test]
fn original_direct_replay_needs_no_new_allocation_after_parent_exhaustion() {
    let parent = SharedMemoryBudget::new(4 * 1024 * 1024);
    let catalog = setup(&parent);
    let held = parent.reserve(parent.available_bytes()).unwrap();
    catalog
        .activate(Generation(1), None, CommitSeq(11), CommitSeq(11))
        .unwrap();
    assert_eq!(parent.available_bytes(), 0);
    catalog
        .activate(
            Generation(2),
            Some(Generation(1)),
            CommitSeq(12),
            CommitSeq(12),
        )
        .unwrap();
    catalog
        .rollback(Generation(1), Generation(2), CommitSeq(13), CommitSeq(13))
        .unwrap();
    assert_eq!(parent.available_bytes(), 0);
    assert_eq!(catalog.summary().unwrap().revision, 5);
    drop(held);
}

#[test]
fn outstanding_ticket_sponsors_original_metadata_until_final_drop() {
    let parent = SharedMemoryBudget::new(4 * 1024 * 1024);
    let catalog = setup(&parent);
    let prepared = catalog.prepare_activate(&activation(None, 1, 11)).unwrap();
    drop(catalog);
    assert!(parent.usage().used > size_of::<PreparedRetentionCatalogSwitch>());
    drop(prepared);
    assert_eq!(parent.usage().used, 0);
}
