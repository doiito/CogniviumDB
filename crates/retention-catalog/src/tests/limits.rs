use super::*;

fn catalog(limits: RetentionCatalogLimits) -> RetentionCatalog {
    RetentionCatalog::with_memory_and_limits(&SharedMemoryBudget::new(1024 * 1024), limits).unwrap()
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

#[test]
fn every_limit_accepts_exact_and_refuses_one_over_without_allocation() {
    for limits in [
        RetentionCatalogLimits {
            maximum_history_generations: 1,
            maximum_live_generations: 1,
            maximum_building_generations: 1,
            ..Default::default()
        },
        RetentionCatalogLimits {
            maximum_live_generations: 1,
            maximum_building_generations: 1,
            ..Default::default()
        },
        RetentionCatalogLimits {
            maximum_building_generations: 1,
            ..Default::default()
        },
        RetentionCatalogLimits {
            maximum_provider_config_bytes: 2,
            ..Default::default()
        },
    ] {
        let catalog = catalog(limits);
        catalog.register(building(1, 10)).unwrap();
        // Failed still occupies live/history/config, but releases Building.
        if limits.maximum_live_generations == 1 && limits.maximum_history_generations != 1 {
            catalog.mark_failed(Generation(1), "BUILD_FAILED").unwrap();
        }
        let before = catalog.memory_usage();
        let summary = catalog.summary().unwrap();
        let error = catalog.prepare_register(&building(2, 10)).unwrap_err();
        assert_eq!(error.code, "RETENTION_CATALOG_LIMIT_EXCEEDED");
        assert!(error.retryable);
        assert_eq!(catalog.memory_usage(), before);
        assert_eq!(catalog.summary().unwrap(), summary);
    }
}

#[test]
fn failed_discard_releases_live_but_not_history_or_config() {
    let mut catalog = catalog(RetentionCatalogLimits {
        maximum_history_generations: 3,
        maximum_live_generations: 1,
        maximum_building_generations: 1,
        maximum_provider_config_bytes: 4,
    });
    for generation in 1..=2 {
        catalog.register(building(generation, 10)).unwrap();
        catalog
            .mark_failed(Generation(generation), "BUILD_FAILED")
            .unwrap();
        assert_eq!(
            catalog
                .prepare_register(&building(generation + 1, 10))
                .unwrap_err()
                .code,
            "RETENTION_CATALOG_LIMIT_EXCEEDED"
        );
        catalog
            .discard_failed(&[Generation(generation)], CommitSeq(11 + generation))
            .unwrap();
    }
    let summary = catalog.summary().unwrap();
    assert_eq!(summary.total, 2);
    assert_eq!(summary.counts.reclaimed, 2);
    assert_eq!(summary.provider_config_bytes, 4);
    assert_eq!(
        catalog.prepare_register(&building(3, 10)).unwrap_err().code,
        "RETENTION_CATALOG_LIMIT_EXCEEDED"
    );
    // Raising config does not remove historical truth. Exhaust history next.
    catalog
        .set_limits(RetentionCatalogLimits {
            maximum_provider_config_bytes: 6,
            ..catalog.limits()
        })
        .unwrap();
    catalog.register(building(3, 10)).unwrap();
    catalog.mark_failed(Generation(3), "BUILD_FAILED").unwrap();
    catalog
        .discard_failed(&[Generation(3)], CommitSeq(20))
        .unwrap();
    assert_eq!(
        catalog.prepare_register(&building(4, 10)).unwrap_err().code,
        "RETENTION_CATALOG_LIMIT_EXCEEDED"
    );
    assert_eq!(catalog.summary().unwrap().total, 3);
}

#[test]
fn frozen_ready_replacement_does_not_consume_second_history_or_config_slot() {
    let catalog = catalog(RetentionCatalogLimits {
        maximum_history_generations: 1,
        maximum_live_generations: 1,
        maximum_building_generations: 1,
        maximum_provider_config_bytes: 2,
    });
    let record = building(1, 10);
    catalog.register(record.clone()).unwrap();
    let proof = ready(1, 10, 10);
    let mut replacement = record;
    replacement.state = RetentionLifecycleState::Ready;
    replacement.watermark = proof.watermark;
    replacement.artifact = proof.artifact;
    catalog
        .apply_prepared(catalog.prepare_ready(&replacement).unwrap())
        .unwrap();
    let summary = catalog.summary().unwrap();
    assert_eq!(summary.total, 1);
    assert_eq!(summary.provider_config_bytes, 2);
    assert_eq!(summary.counts.building, 0);
    assert_eq!(summary.counts.ready, 1);
}

#[test]
fn direct_ready_insertion_cannot_bypass_live_history_or_config() {
    for limits in [
        RetentionCatalogLimits {
            maximum_history_generations: 1,
            maximum_live_generations: 1,
            maximum_building_generations: 1,
            ..Default::default()
        },
        RetentionCatalogLimits {
            maximum_live_generations: 1,
            maximum_building_generations: 1,
            ..Default::default()
        },
        RetentionCatalogLimits {
            maximum_provider_config_bytes: ready(1, 10, 10).provider_config.len() as u64,
            ..Default::default()
        },
    ] {
        let catalog = catalog(limits);
        catalog.publish_ready(ready(1, 10, 10)).unwrap();
        let before = catalog.memory_usage();
        assert_eq!(
            catalog.prepare_ready(&ready(2, 10, 10)).unwrap_err().code,
            "RETENTION_CATALOG_LIMIT_EXCEEDED"
        );
        assert_eq!(catalog.memory_usage(), before);
    }
}

#[test]
fn exclusive_policy_change_is_atomic_and_invalidates_old_prepared_not_revision() {
    let mut catalog = catalog(RetentionCatalogLimits::default());
    let prepared = catalog.prepare_register(&building(1, 10)).unwrap();
    let before = catalog.summary().unwrap();
    let limits = RetentionCatalogLimits {
        maximum_building_generations: 1,
        ..Default::default()
    };
    catalog.set_limits(limits).unwrap();
    assert_eq!(catalog.summary().unwrap(), before);
    assert_eq!(
        catalog.apply_prepared(prepared).unwrap_err().code,
        "RETENTION_CATALOG_PREPARED_STALE"
    );
    catalog.register(building(1, 10)).unwrap();
    let invalid = RetentionCatalogLimits {
        maximum_building_generations: 0,
        ..limits
    };
    assert_eq!(
        catalog.set_limits(invalid).unwrap_err().code,
        "INVALID_RETENTION_CATALOG_LIMITS"
    );
    let too_small = RetentionCatalogLimits {
        maximum_provider_config_bytes: 1,
        ..limits
    };
    assert_eq!(
        catalog.set_limits(too_small).unwrap_err().code,
        "RETENTION_CATALOG_LIMIT_EXCEEDED"
    );
    assert_eq!(catalog.limits(), limits);
    assert_eq!(catalog.summary().unwrap().total, 1);
}

#[test]
fn same_revision_preparations_cannot_oversubscribe_committed_quota() {
    let catalog = catalog(RetentionCatalogLimits {
        maximum_history_generations: 1,
        maximum_live_generations: 1,
        maximum_building_generations: 1,
        ..Default::default()
    });
    let first = catalog.prepare_register(&building(1, 10)).unwrap();
    let second = catalog.prepare_register(&building(2, 10)).unwrap();
    catalog.apply_prepared(first).unwrap();
    assert_eq!(
        catalog.apply_prepared(second).unwrap_err().code,
        "RETENTION_CATALOG_PREPARED_STALE"
    );
    assert_eq!(catalog.summary().unwrap().total, 1);
    assert!(catalog.get(Generation(2)).unwrap().is_none());
}

#[test]
fn invalid_policy_is_denied_before_metadata_parent_admission() {
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let defaults = RetentionCatalogLimits::default();
    for limits in [
        RetentionCatalogLimits {
            maximum_history_generations: 0,
            ..defaults
        },
        RetentionCatalogLimits {
            maximum_live_generations: 0,
            ..defaults
        },
        RetentionCatalogLimits {
            maximum_building_generations: 0,
            ..defaults
        },
        RetentionCatalogLimits {
            maximum_provider_config_bytes: 0,
            ..defaults
        },
        RetentionCatalogLimits {
            maximum_live_generations: 65_537,
            ..defaults
        },
        RetentionCatalogLimits {
            maximum_building_generations: 1_025,
            ..defaults
        },
    ] {
        assert_eq!(
            RetentionCatalog::with_memory_and_limits(&parent, limits)
                .unwrap_err()
                .code,
            "INVALID_RETENTION_CATALOG_LIMITS"
        );
        assert_eq!(parent.usage().peak, 0);
    }
    let maximum = RetentionCatalogLimits {
        maximum_history_generations: u64::MAX,
        maximum_live_generations: u64::MAX,
        maximum_building_generations: u64::MAX,
        maximum_provider_config_bytes: u64::MAX,
    };
    maximum.validate().unwrap();
    assert_eq!(
        serde_json::from_slice::<RetentionCatalogLimits>(&serde_json::to_vec(&maximum).unwrap())
            .unwrap(),
        maximum
    );
    assert!(
        serde_json::from_str::<RetentionCatalogLimits>(
            r#"{"maximum_history_generations":18446744073709551616}"#
        )
        .is_err()
    );
}

#[test]
fn summary_overflow_and_invalid_live_arithmetic_fail_closed() {
    let catalog = catalog(RetentionCatalogLimits::default());
    catalog.state.write().unwrap().summary.total = u64::MAX;
    let before = catalog.memory_usage();
    assert_eq!(
        catalog.prepare_register(&building(1, 10)).unwrap_err().code,
        "RETENTION_CATALOG_STATISTICS"
    );
    assert_eq!(catalog.memory_usage(), before);
    let mut catalog = catalog;
    let state = catalog.state.get_mut().unwrap();
    state.summary.total = 0;
    state.summary.counts.reclaimed = 1;
    assert_eq!(
        catalog
            .set_limits(RetentionCatalogLimits::default())
            .unwrap_err()
            .code,
        "RETENTION_CATALOG_STATISTICS"
    );
}
