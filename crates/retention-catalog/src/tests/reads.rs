use super::*;

#[test]
fn selected_try_inventory_is_nonblocking_and_rejects_whole_missing_batch() {
    let catalog = RetentionCatalog::default();
    catalog.register(building(1, 10)).unwrap();
    catalog.publish_ready(ready(2, 10, 10)).unwrap();
    {
        let held = catalog.state.write().unwrap();
        assert_eq!(
            catalog
                .try_visit_selected_bindings::<()>(&[Generation(1)], |_, _| panic!(
                    "no visit behind writer"
                ))
                .unwrap_err()
                .code,
            "RETENTION_CATALOG_BUSY"
        );
        drop(held);
    }
    let mut seen = Vec::new();
    catalog
        .try_visit_selected_bindings(&[Generation(1), Generation(2)], |id, digest| {
            seen.push((id, digest.is_some()));
            Ok::<_, ()>(())
        })
        .unwrap()
        .unwrap();
    assert_eq!(seen, [(Generation(1), false), (Generation(2), true)]);
    for ids in [
        vec![],
        vec![Generation(1), Generation(3)],
        vec![Generation(2), Generation(1)],
        vec![Generation(1), Generation(1)],
    ] {
        assert!(
            catalog
                .try_visit_selected_bindings::<()>(&ids, |_, _| panic!("invalid whole batch"))
                .is_err()
        );
    }
    assert_eq!(
        catalog
            .try_visit_selected_bindings(&[Generation(1)], |_, _| Err("stop"))
            .unwrap(),
        Err("stop")
    );
}

#[test]
fn selected_inventory_is_canonical_borrowed_and_preserves_unbound_members() {
    let catalog = RetentionCatalog::default();
    catalog.register(building(1, 10)).unwrap();
    catalog.publish_ready(ready(2, 10, 10)).unwrap();
    catalog.publish_ready(ready(3, 10, 10)).unwrap();
    let digest = {
        let state = catalog.read().unwrap();
        std::ptr::from_ref(
            &state.entries[&Generation(2)]
                .artifact
                .as_ref()
                .unwrap()
                .manifest_digest,
        )
    };
    let mut visited = Vec::new();
    catalog
        .visit_selected_bindings(&[Generation(1), Generation(2)], |generation, binding| {
            visited.push(generation);
            match generation.0 {
                1 => assert!(binding.is_none()),
                2 => assert!(std::ptr::eq(binding.unwrap(), digest)),
                _ => panic!("unselected member"),
            }
            Ok::<_, ()>(())
        })
        .unwrap()
        .unwrap();
    assert_eq!(visited, [Generation(1), Generation(2)]);
    for generations in [
        vec![],
        vec![Generation(0)],
        vec![Generation(2), Generation(1)],
        vec![Generation(1), Generation(1)],
        vec![Generation(1), Generation(4)],
        (1..=257).map(Generation).collect(),
    ] {
        assert!(
            catalog
                .visit_selected_bindings::<()>(&generations, |_, _| panic!(
                    "invalid before visitor"
                ))
                .is_err()
        );
    }
    let result = catalog
        .visit_selected_bindings(&[Generation(1), Generation(2)], |_, _| Err("stop"))
        .unwrap();
    assert_eq!(result, Err("stop"));
}

#[test]
fn next_generation_is_monotonic_across_failed_and_reclaimed_records() {
    let catalog = RetentionCatalog::default();
    assert_eq!(catalog.next_generation().unwrap(), Generation(1));
    // Selection is observational: reading twice does not consume an identity.
    assert_eq!(catalog.next_generation().unwrap(), Generation(1));
    catalog.publish_ready(ready(3, 10, 10)).unwrap();
    catalog
        .activate(Generation(3), None, CommitSeq(11), CommitSeq(11))
        .unwrap();
    catalog.publish_ready(ready(8, 12, 12)).unwrap();
    catalog
        .activate(
            Generation(8),
            Some(Generation(3)),
            CommitSeq(13),
            CommitSeq(13),
        )
        .unwrap();
    catalog
        .rollback(Generation(3), Generation(8), CommitSeq(14), CommitSeq(14))
        .unwrap();
    catalog.reclaim(&[Generation(8)], CommitSeq(15)).unwrap();
    assert_eq!(catalog.next_generation().unwrap(), Generation(9));
    catalog.register(building(12, 16)).unwrap();
    catalog.mark_failed(Generation(12), "BUILD_FAILED").unwrap();
    assert_eq!(catalog.next_generation().unwrap(), Generation(13));
    assert!(catalog.register(building(11, 16)).is_err());
    assert_eq!(catalog.next_generation().unwrap(), Generation(13));
}

#[test]
fn next_generation_overflow_is_rejected_without_mutation() {
    let catalog = RetentionCatalog::default();
    catalog.register(building(u64::MAX, 10)).unwrap();
    let before = catalog.records().unwrap();
    assert_eq!(
        catalog.next_generation().unwrap_err().code,
        "RETENTION_GENERATION_EXHAUSTED"
    );
    assert_eq!(catalog.records().unwrap(), before);
}

#[test]
fn inventory_is_ordered_and_keeps_failed_bound_generations() {
    let catalog = RetentionCatalog::default();
    catalog.register(building(1, 10)).unwrap();
    catalog.publish_ready(ready(2, 10, 10)).unwrap();
    catalog
        .activate(Generation(2), None, CommitSeq(11), CommitSeq(11))
        .unwrap();
    catalog.publish_ready(ready(3, 12, 12)).unwrap();
    catalog
        .activate(
            Generation(3),
            Some(Generation(2)),
            CommitSeq(13),
            CommitSeq(13),
        )
        .unwrap();
    catalog.publish_ready(ready(4, 14, 14)).unwrap();
    catalog.mark_failed(Generation(4), "OPEN_FAILED").unwrap();
    catalog.publish_ready(ready(5, 14, 14)).unwrap();
    catalog.register(building(6, 14)).unwrap();
    catalog.mark_failed(Generation(6), "BUILD_FAILED").unwrap();

    let inventory = |catalog: &RetentionCatalog| {
        let mut entries = Vec::new();
        catalog
            .visit_bound_artifacts(|generation, digest| {
                entries.push((generation.0, digest.clone()));
                Ok::<(), ()>(())
            })
            .unwrap()
            .unwrap();
        entries
    };
    let expected = [2, 3, 4, 5]
        .into_iter()
        .map(|generation| {
            (
                generation,
                Digest::blake3(format!("manifest-{generation}").as_bytes()),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(inventory(&catalog), expected);
    catalog.reclaim(&[Generation(2)], CommitSeq(15)).unwrap();
    assert_eq!(inventory(&catalog), expected[1..]);
}

#[test]
fn inventory_borrows_digest_without_cloning_large_config() {
    let catalog = RetentionCatalog::default();
    let mut record = ready(1, 10, 10);
    record.provider_config = vec![b'x'; MAX_RETENTION_PROVIDER_CONFIG_BYTES];
    record.descriptor.config_digest = Digest::blake3(&record.provider_config);
    catalog.publish_ready(record).unwrap();
    let original_digest = {
        let state = catalog.read().unwrap();
        std::ptr::from_ref(
            &state.entries[&Generation(1)]
                .artifact
                .as_ref()
                .unwrap()
                .manifest_digest,
        )
    };
    let mut calls = 0;
    catalog
        .visit_bound_artifacts(|generation, digest| {
            assert_eq!(generation, Generation(1));
            assert!(std::ptr::eq(digest, original_digest));
            calls += 1;
            Ok::<(), ()>(())
        })
        .unwrap()
        .unwrap();
    assert_eq!(calls, 1);
}

#[test]
fn visitor_error_stops_before_later_entries_and_does_not_mutate_catalog() {
    let catalog = RetentionCatalog::default();
    for generation in 1..=4 {
        catalog.publish_ready(ready(generation, 10, 10)).unwrap();
    }
    let before = catalog.records().unwrap();
    let mut visited = Vec::new();
    let result = catalog
        .visit_bound_artifacts(|generation, _| {
            visited.push(generation.0);
            if generation.0 == 2 {
                Err("copy failed")
            } else {
                Ok(())
            }
        })
        .unwrap();
    assert_eq!(result, Err("copy failed"));
    assert_eq!(visited, [1, 2]);
    assert_eq!(catalog.records().unwrap(), before);
}

#[test]
fn empty_and_unbound_inventory_never_calls_visitor() {
    let catalog = RetentionCatalog::default();
    for generation in 0..3 {
        if generation != 0 {
            catalog.register(building(generation, 10)).unwrap();
        }
        catalog
            .visit_bound_artifacts::<()>(|_, _| panic!("unbound inventory must be empty"))
            .unwrap()
            .unwrap();
    }
}

#[test]
fn visitor_panic_releases_read_lock_and_preserves_catalog() {
    let catalog = RetentionCatalog::default();
    catalog.publish_ready(ready(1, 10, 10)).unwrap();
    let before = catalog.records().unwrap();
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = catalog.visit_bound_artifacts::<()>(|_, _| panic!("visitor panicked"));
    }));
    assert!(panic.is_err());
    assert_eq!(catalog.records().unwrap(), before);
    catalog.register(building(2, 10)).unwrap();
    assert_eq!(catalog.next_generation().unwrap(), Generation(3));
}

#[test]
fn poisoned_catalog_rejects_reads_before_calling_visitor() {
    let catalog = std::sync::Arc::new(RetentionCatalog::default());
    let writer = catalog.clone();
    assert!(
        std::thread::spawn(move || {
            let _guard = writer.state.write().unwrap();
            panic!("poison catalog writer");
        })
        .join()
        .is_err()
    );
    assert_eq!(
        catalog.next_generation().unwrap_err().code,
        "RETENTION_CATALOG_POISONED"
    );
    assert_eq!(
        catalog
            .visit_bound_artifacts::<()>(|_, _| panic!("poison must precede visitor"))
            .unwrap_err()
            .code,
        "RETENTION_CATALOG_POISONED"
    );
}
