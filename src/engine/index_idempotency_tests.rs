use super::*;

fn assert_conflict_without_commit<T>(database: &Database, expected_head: u64, result: Result<T>) {
    assert!(matches!(result, Err(Error::Conflict(_))));
    assert_eq!(database.metrics().unwrap().commit_seq, expected_head);
}

#[test]
fn index_management_idempotency_binds_exact_request_and_recovers() {
    let directory = tempfile::tempdir().unwrap();
    let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let build_two = IndexBuildRequest {
        index_id: "resource-current".into(),
        provider: "builtin.scalar".into(),
        config: serde_json::json!({"mode": "scalar-v2"}),
    };
    let built_two = database
        .build_index_generation("system", "exact-build-two", &build_two)
        .unwrap();
    assert_eq!(built_two.version, 2);
    assert!(
        database
            .build_index_generation("system", "exact-build-two", &build_two)
            .unwrap()
            .idempotent_replay
    );
    let head_after_build_two = database.metrics().unwrap().commit_seq;
    assert_conflict_without_commit(
        &database,
        head_after_build_two,
        database.build_index_generation(
            "system",
            "exact-build-two",
            &IndexBuildRequest {
                config: serde_json::json!({"mode": "drift"}),
                ..build_two.clone()
            },
        ),
    );

    let activate_two = IndexActivationRequest {
        generation: 2,
        expected_active_generation: Some(1),
    };
    database
        .activate_index_generation(
            "system",
            "resource-current",
            "exact-activate-two",
            &activate_two,
        )
        .unwrap();
    assert!(
        database
            .activate_index_generation(
                "system",
                "resource-current",
                "exact-activate-two",
                &activate_two,
            )
            .unwrap()
            .idempotent_replay
    );
    let head_after_activate_two = database.metrics().unwrap().commit_seq;
    assert_conflict_without_commit(
        &database,
        head_after_activate_two,
        database.activate_index_generation(
            "system",
            "resource-current",
            "exact-activate-two",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        ),
    );

    let build_three = IndexBuildRequest {
        config: serde_json::json!({"mode": "scalar-v3"}),
        ..build_two.clone()
    };
    database
        .build_index_generation("system", "exact-build-three", &build_three)
        .unwrap();
    database
        .activate_index_generation(
            "system",
            "resource-current",
            "exact-activate-three",
            &IndexActivationRequest {
                generation: 3,
                expected_active_generation: Some(2),
            },
        )
        .unwrap();
    let rollback_two = IndexRollbackRequest {
        target_generation: 2,
        expected_active_generation: 3,
    };
    database
        .rollback_index_generation(
            "system",
            "resource-current",
            "exact-rollback-two",
            &rollback_two,
        )
        .unwrap();
    assert!(
        database
            .rollback_index_generation(
                "system",
                "resource-current",
                "exact-rollback-two",
                &rollback_two,
            )
            .unwrap()
            .idempotent_replay
    );
    let head_after_rollback = database.metrics().unwrap().commit_seq;
    assert_conflict_without_commit(
        &database,
        head_after_rollback,
        database.rollback_index_generation(
            "system",
            "resource-current",
            "exact-rollback-two",
            &IndexRollbackRequest {
                target_generation: 3,
                expected_active_generation: 2,
            },
        ),
    );

    let reclaim = IndexReclaimRequest {
        retain_retired_generations: 0,
        minimum_retired_commits: 0,
        max_reclaims: 16,
        quarantine_grace_seconds: 3_600,
    };
    database
        .reclaim_index_generations("system", "resource-current", "exact-reclaim", &reclaim)
        .unwrap();
    assert!(
        database
            .reclaim_index_generations("system", "resource-current", "exact-reclaim", &reclaim,)
            .unwrap()
            .transaction
            .idempotent_replay
    );
    let final_head = database.metrics().unwrap().commit_seq;
    assert_conflict_without_commit(
        &database,
        final_head,
        database.reclaim_index_generations(
            "system",
            "resource-current",
            "exact-reclaim",
            &IndexReclaimRequest {
                max_reclaims: 15,
                ..reclaim.clone()
            },
        ),
    );
    drop(database);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert!(
        reopened
            .build_index_generation("system", "exact-build-two", &build_two)
            .unwrap()
            .idempotent_replay
    );
    assert!(
        reopened
            .activate_index_generation(
                "system",
                "resource-current",
                "exact-activate-two",
                &activate_two,
            )
            .unwrap()
            .idempotent_replay
    );
    assert!(
        reopened
            .rollback_index_generation(
                "system",
                "resource-current",
                "exact-rollback-two",
                &rollback_two,
            )
            .unwrap()
            .idempotent_replay
    );
    assert!(
        reopened
            .reclaim_index_generations("system", "resource-current", "exact-reclaim", &reclaim,)
            .unwrap()
            .transaction
            .idempotent_replay
    );
    assert_eq!(reopened.metrics().unwrap().commit_seq, final_head);
    assert!(reopened.verify().unwrap().valid);
}
