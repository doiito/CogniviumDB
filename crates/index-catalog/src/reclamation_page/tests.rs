use super::*;
use crate::frontier_tests::ready;
use cognivium_common::Deadline;

fn fixture(count: u64, bound: bool) -> (IndexCatalog, IndexId, CommitSeq) {
    let catalog = IndexCatalog::default();
    let id = IndexId::parse("recovery-pages").unwrap();
    for generation in 1..=count {
        let mut record = ready(
            id.as_str(),
            generation,
            10 + generation,
            ConsistencyCapability::Synchronous,
        );
        record.provider_config = vec![b'x'; 64 * 1024];
        record.descriptor.config_digest = Digest::blake3(&record.provider_config);
        if bound {
            record.artifact = Some(GenerationArtifact {
                manifest_digest: Digest::blake3(&generation.to_be_bytes()),
                encryption: None,
                watermark: record.watermark,
                total_bytes: 1,
                verification: IndexVerificationReport {
                    checked_files: 1,
                    ..Default::default()
                },
            });
        }
        catalog.publish_ready(record).unwrap();
        catalog
            .activate(
                &id,
                Generation(generation),
                (generation > 1).then_some(Generation(generation - 1)),
                CommitSeq(10 + generation),
            )
            .unwrap();
    }
    let commit = CommitSeq(count + 20);
    let generations: Vec<_> = (1..count).map(Generation).collect();
    for batch in generations.chunks(256) {
        catalog.reclaim(&id, batch, commit).unwrap();
    }
    catalog.verify(None).unwrap();
    (catalog, id, commit)
}

fn budget(count: usize) -> ResourceBudget {
    ResourceBudget::new(count, 91, Deadline::unbounded())
}

#[test]
fn borrowed_pages_match_complete_authority_without_cloning_large_configs() {
    let (catalog, id, commit) = fixture(600, true);
    let pointers = catalog
        .read()
        .unwrap()
        .entries
        .iter()
        .map(|((_, generation), record)| {
            (
                *generation,
                std::ptr::from_ref(&record.artifact.as_ref().unwrap().manifest_digest),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let artifact_pointers = catalog
        .read()
        .unwrap()
        .entries
        .iter()
        .map(|((_, generation), record)| {
            (
                *generation,
                std::ptr::from_ref(record.artifact.as_ref().unwrap()),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let memory = SharedMemoryBudget::new(64 * 1024);
    let filter = IndexReclamationFilter {
        index_id: Some(id),
        reclaimed_through: commit,
        excluded_commit: None,
    };
    let mut cursor = None;
    let mut work = budget(1000);
    let mut visited = Vec::new();
    let mut total = 0;
    loop {
        let page = catalog
            .visit_reclamation_page(
                IndexReclamationPageRequest {
                    after: cursor.as_ref(),
                    filter: &filter,
                    maximum_examined: 256,
                },
                &memory,
                &mut work,
                |_, generation, digest| {
                    assert!(std::ptr::eq(digest, pointers[&generation]));
                    visited.push(generation.0);
                    Ok(())
                },
            )
            .unwrap();
        assert!(page.examined <= 256);
        total += page.examined;
        cursor = page.into_continuation();
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(visited, (1..600).collect::<Vec<_>>());
    assert_eq!(total, 600);
    assert_eq!(work.remaining_candidates(), 400);
    assert_eq!(work.remaining_io_bytes(), 91);
    assert_eq!(memory.usage().used, 0);
    assert!(memory.usage().peak < 32 * 1024);

    let mut cursor = None;
    let mut work = budget(1000);
    let mut visited = Vec::new();
    loop {
        let page = catalog
            .visit_reclamation_artifact_page(
                IndexReclamationPageRequest {
                    after: cursor.as_ref(),
                    filter: &filter,
                    maximum_examined: 256,
                },
                &memory,
                &mut work,
                |_, generation, artifact| {
                    assert!(std::ptr::eq(artifact, artifact_pointers[&generation]));
                    visited.push(generation.0);
                    Ok(())
                },
            )
            .unwrap();
        cursor = page.into_continuation();
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(visited, (1..600).collect::<Vec<_>>());
    assert_eq!(work.remaining_candidates(), 400);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn zero_match_pages_keep_progress_and_head_exclusion_bind_complete_context() {
    let (catalog, id, commit) = fixture(4, true);
    let memory = SharedMemoryBudget::new(64 * 1024);
    let filter = IndexReclamationFilter {
        index_id: Some(id.clone()),
        reclaimed_through: CommitSeq(commit.0 - 1),
        excluded_commit: None,
    };
    let mut work = budget(20);
    let result = catalog
        .visit_reclamation_page(
            IndexReclamationPageRequest {
                after: None,
                filter: &filter,
                maximum_examined: 2,
            },
            &memory,
            &mut work,
            |_, _, _| panic!("future debt"),
        )
        .unwrap();
    assert_eq!((result.examined, result.matched), (2, 0));
    let cursor = result.into_continuation().unwrap();
    let changed = IndexReclamationFilter {
        reclaimed_through: commit,
        ..filter.clone()
    };
    assert_eq!(
        catalog
            .visit_reclamation_page(
                IndexReclamationPageRequest {
                    after: Some(&cursor),
                    filter: &changed,
                    maximum_examined: 2
                },
                &memory,
                &mut work,
                |_, _, _| panic!("changed context")
            )
            .unwrap_err()
            .code,
        "CATALOG_SCAN_CURSOR"
    );
    let excluded = IndexReclamationFilter {
        index_id: Some(id),
        reclaimed_through: commit,
        excluded_commit: Some(commit),
    };
    let result = catalog
        .visit_reclamation_page(
            IndexReclamationPageRequest {
                after: None,
                filter: &excluded,
                maximum_examined: 2,
            },
            &memory,
            &mut work,
            |_, _, _| panic!("fresh exclusion"),
        )
        .unwrap();
    assert_eq!((result.examined, result.matched), (2, 0));
    assert!(result.continuation().is_some());
}

#[test]
fn foreign_instance_busy_and_insufficient_parent_refuse_without_callback() {
    let (catalog, id, commit) = fixture(3, true);
    let memory = SharedMemoryBudget::new(64 * 1024);
    let filter = IndexReclamationFilter {
        index_id: Some(id),
        reclaimed_through: commit,
        excluded_commit: None,
    };
    let mut work = budget(20);
    let cursor = catalog
        .visit_reclamation_page(
            IndexReclamationPageRequest {
                after: None,
                filter: &filter,
                maximum_examined: 1,
            },
            &memory,
            &mut work,
            |_, _, _| Ok(()),
        )
        .unwrap()
        .into_continuation()
        .unwrap();
    let other = IndexCatalog::default();
    assert_eq!(
        other
            .visit_reclamation_page(
                IndexReclamationPageRequest {
                    after: Some(&cursor),
                    filter: &filter,
                    maximum_examined: 1
                },
                &memory,
                &mut work,
                |_, _, _| panic!("foreign")
            )
            .unwrap_err()
            .code,
        "CATALOG_SCAN_CURSOR"
    );
    let used = memory.usage().used;
    let held = memory.reserve(memory.usage().limit - used - 1).unwrap();
    assert_eq!(
        catalog
            .visit_reclamation_page(
                IndexReclamationPageRequest {
                    after: Some(&cursor),
                    filter: &filter,
                    maximum_examined: 1
                },
                &memory,
                &mut work,
                |_, _, _| panic!("unpaid")
            )
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    drop(held);
    let lock = catalog.write().unwrap();
    let error = catalog
        .visit_reclamation_page(
            IndexReclamationPageRequest {
                after: Some(&cursor),
                filter: &filter,
                maximum_examined: 1,
            },
            &memory,
            &mut work,
            |_, _, _| panic!("busy"),
        )
        .unwrap_err();
    assert_eq!(error.code, "INDEX_CATALOG_BUSY");
    assert!(error.retryable);
    drop(lock);
    drop(cursor);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn unbound_tombstones_and_other_index_ranges_are_not_artifact_debt() {
    let (catalog, id, commit) = fixture(3, false);
    let memory = SharedMemoryBudget::new(64 * 1024);
    let mut work = budget(20);
    let filter = IndexReclamationFilter {
        index_id: Some(id),
        reclaimed_through: commit,
        excluded_commit: None,
    };
    let result = catalog
        .visit_reclamation_page(
            IndexReclamationPageRequest {
                after: None,
                filter: &filter,
                maximum_examined: 256,
            },
            &memory,
            &mut work,
            |_, _, _| panic!("unbound"),
        )
        .unwrap();
    assert_eq!((result.examined, result.matched), (3, 0));
    assert!(result.continuation().is_none());
    let other = IndexReclamationFilter {
        index_id: Some(IndexId::parse("unrelated").unwrap()),
        ..filter
    };
    let result = catalog
        .visit_reclamation_page(
            IndexReclamationPageRequest {
                after: None,
                filter: &other,
                maximum_examined: 256,
            },
            &memory,
            &mut work,
            |_, _, _| panic!("wrong domain"),
        )
        .unwrap();
    assert_eq!((result.examined, result.matched), (0, 0));
    assert_eq!(memory.usage().used, 0);
}
