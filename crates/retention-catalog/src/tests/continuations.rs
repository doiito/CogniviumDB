use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};
use cognivium_retention_api::{
    MAX_RETENTION_CONTINUATION_JSON_BYTES, RetentionCatalogContinuation,
};

use super::*;

fn populated() -> RetentionCatalog {
    let catalog = RetentionCatalog::default();
    for generation in 1..=6 {
        catalog.register(building(generation, 10)).unwrap();
    }
    catalog
}

fn work(candidates: usize) -> ResourceBudget {
    ResourceBudget::new(candidates, 0, Deadline::unbounded())
}

fn first(catalog: &RetentionCatalog) -> (RetentionCatalogCursor, RetentionCatalogContinuation) {
    let memory = SharedMemoryBudget::new(64 * 1024);
    let page = catalog
        .page(
            RetentionCatalogPageRequest {
                limit: 1,
                ..Default::default()
            },
            &memory,
            &mut work(1),
        )
        .unwrap();
    let cursor = page.continuation().unwrap().clone();
    let position = catalog.export_cursor(&cursor).unwrap();
    drop(page);
    assert_eq!(memory.usage().used, 0);
    (cursor, position)
}

#[test]
fn transport_roundtrip_retains_original_page_budgets_and_releases_output() {
    let catalog = populated();
    let (_, position) = first(&catalog);
    let wire = serde_json::to_vec(&position).unwrap();
    assert!(wire.len() <= MAX_RETENTION_CONTINUATION_JSON_BYTES);
    let decoded = serde_json::from_slice(&wire).unwrap();
    let cursor = catalog.resume_cursor(&decoded).unwrap();
    let memory = SharedMemoryBudget::new(64 * 1024);
    let mut budget = work(2);
    let page = catalog
        .page(
            RetentionCatalogPageRequest {
                after: Some(&cursor),
                limit: 2,
                ..Default::default()
            },
            &memory,
            &mut budget,
        )
        .unwrap();
    assert_eq!(
        page.rows()
            .iter()
            .map(|row| row.generation)
            .collect::<Vec<_>>(),
        [2, 3]
    );
    assert_eq!(page.examined(), 2);
    assert_eq!(budget.remaining_candidates(), 0);
    assert!(memory.usage().used > 0);
    drop(page);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn scoped_export_resume_requires_exact_scope_and_cannot_use_internal_path() {
    let catalog = populated();
    let (cursor, internal) = first(&catalog);
    let scoped = catalog.export_scoped_cursor(&cursor, &[4; 32]).unwrap();
    assert!(catalog.resume_scoped_cursor(&scoped, &[4; 32]).is_ok());
    assert_eq!(
        catalog.resume_cursor(&scoped).unwrap_err().code,
        "RETENTION_CATALOG_CURSOR"
    );
    assert_eq!(
        catalog
            .resume_scoped_cursor(&internal, &[4; 32])
            .unwrap_err()
            .code,
        "RETENTION_CATALOG_CURSOR"
    );
    for byte in 0..32 {
        let mut scope = [4; 32];
        scope[byte] ^= 1;
        assert_eq!(
            catalog
                .resume_scoped_cursor(&scoped, &scope)
                .unwrap_err()
                .code,
            "RETENTION_CATALOG_CURSOR"
        );
    }
    catalog.mark_failed(Generation(1), "FAILED").unwrap();
    assert_eq!(
        catalog
            .resume_scoped_cursor(&scoped, &[4; 32])
            .unwrap_err()
            .code,
        "RETENTION_CATALOG_CURSOR"
    );
}

#[test]
fn every_signed_field_and_mac_bit_tamper_is_rejected_without_catalog_change() {
    let catalog = populated();
    let (_, original) = first(&catalog);
    let before = catalog.read_status().unwrap();
    let mut mutations = Vec::new();
    let mut changed = original;
    changed.version += 1;
    mutations.push(changed);
    for byte in 0..16 {
        let mut changed = original;
        changed.catalog_epoch[byte] ^= 1;
        mutations.push(changed);
    }
    for bit in 0..64 {
        let mut changed = original;
        changed.revision ^= 1 << bit;
        mutations.push(changed);
        let mut changed = original;
        changed.after_generation ^= 1 << bit;
        mutations.push(changed);
    }
    for state in [
        RetentionLifecycleState::Building,
        RetentionLifecycleState::Failed,
    ] {
        let mut changed = original;
        changed.state = Some(state);
        mutations.push(changed);
    }
    for bit in 0..256 {
        let mut changed = original;
        changed.authentication[bit / 8] ^= 1 << (bit % 8);
        mutations.push(changed);
    }
    for changed in mutations {
        let error = catalog.resume_cursor(&changed).unwrap_err();
        assert_eq!(error.code, "RETENTION_CATALOG_CURSOR");
        assert!(!error.retryable);
    }
    assert_eq!(catalog.read_status().unwrap(), before);
}

#[test]
fn another_catalog_or_reconstructed_same_revision_cannot_resume_or_export() {
    let catalog = populated();
    let other = populated();
    let (cursor, position) = first(&catalog);
    assert_eq!(catalog.read_status().unwrap(), other.read_status().unwrap());
    assert_eq!(
        other.resume_cursor(&position).unwrap_err().code,
        "RETENTION_CATALOG_CURSOR"
    );
    assert_eq!(
        other.export_cursor(&cursor).unwrap_err().code,
        "RETENTION_CATALOG_CURSOR"
    );
}

#[test]
fn move_and_failed_mutation_keep_position_but_successful_transition_expires_it() {
    let catalog = Box::new(populated());
    let (cursor, position) = first(&catalog);
    assert!(catalog.register(building(1, 10)).is_err());
    assert!(catalog.resume_cursor(&position).is_ok());
    assert_eq!(catalog.export_cursor(&cursor).unwrap(), position);
    catalog.mark_failed(Generation(1), "FAILED").unwrap();
    assert_eq!(
        catalog.resume_cursor(&position).unwrap_err().code,
        "RETENTION_CATALOG_CURSOR"
    );
    assert_eq!(
        catalog.export_cursor(&cursor).unwrap_err().code,
        "RETENTION_CATALOG_CURSOR"
    );
}

#[test]
fn filtered_empty_pages_resume_by_examined_position_and_cannot_change_filter() {
    let catalog = populated();
    catalog.mark_failed(Generation(5), "FAILED").unwrap();
    let memory = SharedMemoryBudget::new(64 * 1024);
    let mut budget = work(6);
    let request = RetentionCatalogPageRequest {
        state: Some(RetentionLifecycleState::Failed),
        maximum_examined: 2,
        ..Default::default()
    };
    let first = catalog.page(request, &memory, &mut budget).unwrap();
    assert!(first.rows().is_empty());
    let position = catalog
        .export_cursor(first.continuation().unwrap())
        .unwrap();
    assert_eq!(position.after_generation, 2);
    drop(first);
    let cursor = catalog.resume_cursor(&position).unwrap();
    let remaining = budget.remaining_candidates();
    assert_eq!(
        catalog
            .page(
                RetentionCatalogPageRequest {
                    after: Some(&cursor),
                    state: None,
                    ..request
                },
                &memory,
                &mut budget,
            )
            .unwrap_err()
            .code,
        "RETENTION_CATALOG_CURSOR"
    );
    assert_eq!(budget.remaining_candidates(), remaining);
    let second = catalog
        .page(
            RetentionCatalogPageRequest {
                after: Some(&cursor),
                ..request
            },
            &memory,
            &mut budget,
        )
        .unwrap();
    assert!(second.rows().is_empty());
    let position = catalog
        .export_cursor(second.continuation().unwrap())
        .unwrap();
    assert_eq!(position.after_generation, 4);
    drop(second);
    let cursor = catalog.resume_cursor(&position).unwrap();
    let last = catalog
        .page(
            RetentionCatalogPageRequest {
                after: Some(&cursor),
                ..request
            },
            &memory,
            &mut budget,
        )
        .unwrap();
    assert_eq!(last.rows()[0].generation, 5);
    assert!(last.continuation().is_none());
    assert_eq!(budget.remaining_candidates(), 0);
    drop(last);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn resuming_does_not_reset_work_deadline_or_create_an_output_memory_pool() {
    let catalog = populated();
    let (_, position) = first(&catalog);
    let cursor = catalog.resume_cursor(&position).unwrap();
    let memory = SharedMemoryBudget::new(64 * 1024);
    let request = RetentionCatalogPageRequest {
        after: Some(&cursor),
        ..Default::default()
    };
    let mut exhausted = work(0);
    assert!(catalog.page(request, &memory, &mut exhausted).is_err());
    assert_eq!(exhausted.remaining_candidates(), 0);
    assert_eq!(memory.usage().used, 0);
    let mut expired = ResourceBudget::new(3, 0, Deadline::after(std::time::Duration::ZERO));
    assert!(catalog.page(request, &memory, &mut expired).is_err());
    assert_eq!(expired.remaining_candidates(), 3);
    assert_eq!(memory.usage().used, 0);
    let insufficient = SharedMemoryBudget::new(1);
    assert!(catalog.page(request, &insufficient, &mut work(3)).is_err());
    assert_eq!(insufficient.usage().used, 0);
}

#[test]
fn busy_catalog_rejects_export_resume_and_compact_reads_without_waiting() {
    let catalog = populated();
    let (cursor, position) = first(&catalog);
    let guard = catalog.state.write().unwrap();
    for error in [
        catalog.export_cursor(&cursor).unwrap_err(),
        catalog.resume_cursor(&position).unwrap_err(),
        catalog.metadata(Generation(1)).unwrap_err(),
        catalog.read_status().unwrap_err(),
    ] {
        assert_eq!(error.code, "RETENTION_CATALOG_BUSY");
        assert!(error.retryable);
    }
    drop(guard);
    assert!(catalog.resume_cursor(&position).is_ok());
}

#[test]
fn compact_reads_omit_maximal_config_and_keep_coherent_active_summary() {
    let catalog = RetentionCatalog::default();
    let mut record = ready(1, 10, 10);
    record.provider_config = vec![b'x'; MAX_RETENTION_PROVIDER_CONFIG_BYTES];
    record.descriptor.config_digest = Digest::blake3(&record.provider_config);
    catalog.publish_ready(record).unwrap();
    catalog
        .activate(Generation(1), None, CommitSeq(11), CommitSeq(11))
        .unwrap();
    let metadata = catalog.metadata(Generation(1)).unwrap().unwrap();
    assert_eq!(metadata.state, RetentionLifecycleState::Active);
    let wire = serde_json::to_string(&metadata).unwrap();
    assert!(wire.len() <= RETENTION_ROW_JSON_UPPER_BYTES);
    assert!(!wire.contains("provider_config"));
    assert!(!wire.contains("manifest_digest"));
    assert!(!wire.contains("xxx"));
    assert!(catalog.metadata(Generation(9)).unwrap().is_none());
    let status = catalog.read_status().unwrap();
    assert_eq!(status.summary.total, 1);
    assert_eq!(status.summary.counts.active, 1);
    assert_eq!(status.active_generation, Some(Generation(1)));
}

#[test]
fn transported_page_position_and_rows_preserve_maximal_generation_values() {
    let catalog = RetentionCatalog::default();
    catalog.register(building(u64::MAX - 1, 10)).unwrap();
    catalog.register(building(u64::MAX, 10)).unwrap();
    let (_, position) = first(&catalog);
    assert_eq!(position.after_generation, u64::MAX - 1);
    let wire = serde_json::to_vec(&position).unwrap();
    assert!(wire.len() <= MAX_RETENTION_CONTINUATION_JSON_BYTES);
    let position = serde_json::from_slice(&wire).unwrap();
    let cursor = catalog.resume_cursor(&position).unwrap();
    let page = catalog
        .page(
            RetentionCatalogPageRequest {
                after: Some(&cursor),
                ..Default::default()
            },
            &SharedMemoryBudget::new(64 * 1024),
            &mut work(1),
        )
        .unwrap();
    assert_eq!(page.rows()[0].generation, u64::MAX);
    assert!(page.continuation().is_none());
}
