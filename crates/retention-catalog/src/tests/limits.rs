use super::*;

fn catalog(limits: RetentionCatalogLimits) -> RetentionCatalog {
    RetentionCatalog::with_memory_and_limits(&SharedMemoryBudget::new(1024 * 1024), limits)
        .unwrap()
}

#[test]
fn building_one_over_is_denied_before_parent_reserve_or_record_clone() {
    let catalog = catalog(RetentionCatalogLimits {
        maximum_building_generations: 1,
        ..Default::default()
    });
    catalog.register(building(1, 10)).unwrap();
    let memory = catalog.memory_usage();
    let summary = catalog.summary().unwrap();
    let error = catalog.prepare_register(&building(2, 10)).unwrap_err();
    assert_eq!(error.code, "RETENTION_CATALOG_LIMIT_EXCEEDED");
    assert!(error.retryable);
    assert_eq!(catalog.memory_usage(), memory);
    assert_eq!(catalog.summary().unwrap(), summary);
}
