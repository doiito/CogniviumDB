use super::*;

fn budget() -> ResourceBudget {
    ResourceBudget::new(
        10_000,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(3)),
    )
}

#[test]
fn session_keeps_authority_and_directory_across_changes_and_reopen() {
    let root = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(root.path());
    let db = Arc::new(Database::open(config.clone()).unwrap());
    let written = db
        .ingest("t", "one", crate::engine::tests::input())
        .unwrap();
    let mut allowance = budget();
    let session = db
        .freeze_claim_fields("t", Some(written.commit_seq), &allowance)
        .unwrap();
    db.transition_claim(
        "t",
        &written.claim_ids[0],
        "expire",
        &ClaimTransitionRequest {
            expected_system_from: written.commit_seq,
            new_status: ClaimStatus::Expired,
            superseded_by: None,
            actor: "reviewer".into(),
            reason: "closed".into(),
        },
    )
    .unwrap();
    let page = session
        .read_exact_page("subject", "entity:a", None, 64, &mut allowance)
        .unwrap();
    assert_eq!(page.snapshot_seq, written.commit_seq);
    assert_eq!(page.ids, written.claim_ids);
    assert_eq!(
        page.claims[0].as_ref().unwrap().status,
        ClaimStatus::Verified
    );
    assert!(
        page.claims[0]
            .as_ref()
            .unwrap()
            .visible_at(written.commit_seq, 1)
    );
    let live = db.freeze_claim_fields("t", None, &allowance).unwrap();
    assert!(
        live.read_exact_page("subject", "entity:a", None, 64, &mut allowance)
            .unwrap()
            .ids
            .is_empty()
    );
    let historical = db
        .freeze_claim_fields("t", Some(written.commit_seq), &allowance)
        .unwrap();
    let historical_page = historical
        .read_exact_page("subject", "entity:a", None, 64, &mut allowance)
        .unwrap();
    assert_eq!(historical_page.ids, written.claim_ids);
    assert_eq!(
        historical_page.claims[0].as_ref().unwrap().status,
        ClaimStatus::Verified
    );
    drop(historical_page);
    drop(historical);
    drop(live);
    drop(page);
    drop(session);
    drop(db);
    let db = Arc::new(Database::open(config).unwrap());
    let session = db
        .freeze_claim_fields("t", Some(written.commit_seq), &allowance)
        .unwrap();
    assert_eq!(
        session
            .read_exact_page("subject", "entity:a", None, 64, &mut allowance)
            .unwrap()
            .ids,
        written.claim_ids
    );
}

#[test]
fn tenant_work_bytes_and_deadlines_fail_explicitly() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(root.path())).unwrap());
    db.ingest("t", "one", crate::engine::tests::input())
        .unwrap();
    let session = db.freeze_claim_fields("other", None, &budget()).unwrap();
    assert!(
        session
            .read_exact_page("subject", "entity:a", None, 64, &mut budget())
            .unwrap()
            .ids
            .is_empty()
    );
    let session = db.freeze_claim_fields("t", None, &budget()).unwrap();
    for mut allowance in [
        ResourceBudget::new(1, 64 * 1024 * 1024, Deadline::after(Duration::from_secs(3))),
        ResourceBudget::new(10, 1, Deadline::after(Duration::from_secs(3))),
    ] {
        assert!(
            matches!(session.read_exact_page("subject", "entity:a", None, 64, &mut allowance).unwrap_err(), Error::CodedConflict { ref code, .. } if code == "BUDGET_EXCEEDED")
        );
    }
    let expired = ResourceBudget::new(10, 1000, Deadline::after(Duration::ZERO));
    assert!(matches!(
        db.freeze_claim_fields("t", None, &expired).unwrap_err(),
        Error::DeadlineExceeded
    ));
    assert!(
        session
            .read_exact_page("subject", "entity:a", None, 257, &mut budget())
            .is_err()
    );
    assert!(
        db.freeze_claim_fields("t", Some(u64::MAX), &budget())
            .is_err()
    );
    let _held = db.state.write().unwrap();
    let short = ResourceBudget::new(10, 1000, Deadline::after(Duration::from_millis(20)));
    assert!(matches!(
        db.freeze_claim_fields("t", None, &short).unwrap_err(),
        Error::DeadlineExceeded
    ));
}

#[test]
fn result_leases_share_the_parent_and_release_after_failed_admission() {
    let root = tempfile::tempdir().unwrap();
    let mut db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let parent = cognivium_common::SharedMemoryBudget::new(16 * 1024 * 1024);
    db.query_result_memory = query::result_memory::QueryResultMemory::new(parent.clone());
    db.ingest("t", "one", crate::engine::tests::input())
        .unwrap();
    let db = Arc::new(db);
    let session = db.freeze_claim_fields("t", None, &budget()).unwrap();
    let baseline = parent.usage().used;
    let page = session
        .read_exact_page("subject", "entity:a", None, 64, &mut budget())
        .unwrap();
    assert_eq!(page.ids.len(), 1);
    assert!(parent.usage().used > baseline);
    let occupied = parent
        .reserve(parent.usage().limit - parent.usage().used)
        .unwrap();
    assert!(
        matches!(session.read_exact_page("subject", "entity:a", None, 64, &mut budget()).unwrap_err(), Error::Backpressure { ref code, .. } if code == "QUERY_RESULT_MEMORY")
    );
    drop(occupied);
    drop(page);
    assert_eq!(parent.usage().used, baseline);
    drop(session);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn keyset_pages_preserve_one_snapshot_and_one_cumulative_work_allowance() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(root.path())).unwrap());
    let mut expected = Vec::new();
    for ordinal in 0..65 {
        expected.push(
            db.ingest(
                "t",
                &format!("member-{ordinal}"),
                crate::engine::tests::input(),
            )
            .unwrap()
            .claim_ids[0]
                .clone(),
        );
    }
    expected.sort();
    let warm = db
        .claim_field_maintenance_control(budget(), Arc::new(AtomicBool::new(false)), 10, 16384)
        .unwrap();
    let receipt = db
        .run_claim_field_maintenance_controlled("system", &warm)
        .unwrap();
    assert_eq!(receipt.covered_versions, 65);
    assert!(receipt.maintenance.attempted);
    let mut allowance = ResourceBudget::new(
        130,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(3)),
    );
    let session = db.freeze_claim_fields("t", None, &allowance).unwrap();
    let first = session
        .read_exact_page("subject", "entity:a", None, 64, &mut allowance)
        .unwrap();
    assert_eq!(first.visited_postings, 64);
    assert!(!first.exhausted);
    db.ingest("t", "late", crate::engine::tests::input())
        .unwrap();
    let second = session
        .read_exact_page(
            "subject",
            "entity:a",
            first.ids.last().map(String::as_str),
            64,
            &mut allowance,
        )
        .unwrap();
    assert_eq!(first.snapshot_seq, second.snapshot_seq);
    assert_eq!(second.visited_postings, 1);
    assert!(second.exhausted);
    let actual: Vec<_> = first.ids.iter().chain(&second.ids).cloned().collect();
    assert_eq!(actual, expected);
    assert_eq!(allowance.remaining_candidates(), 0);
}

#[test]
fn interrupted_build_only_keeps_complete_rows_and_readers_verify_their_fixed_frontier() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
    let input = crate::engine::tests::input();
    let first = db.ingest("t", "one", input.clone()).unwrap();
    let old = db.freeze_claim_fields("t", None, &budget()).unwrap();
    let second = db.ingest("t", "two", input.clone()).unwrap();
    db.ingest("foreign", "one", input.clone()).unwrap();
    let cancel = Arc::new(AtomicBool::new(false));
    let mut work = budget();
    work.consume_candidates(9999).unwrap();
    let short = db
        .claim_field_maintenance_control(work, cancel.clone(), 1, 4096)
        .unwrap();
    assert!(matches!(
        db.run_claim_field_maintenance_controlled("tenant", &short),
        Err(ClaimFieldRebuildError::Database(Error::Forbidden))
    ));
    assert!(
        matches!(db.run_claim_field_maintenance_controlled("system",&short),Err(ClaimFieldRebuildError::Operation(e)) if e.code=="BUDGET_EXCEEDED")
    );
    let head = db.freeze_claim_fields("t", None, &budget()).unwrap();
    let mut empty = ResourceBudget::new(0, 1024, budget().deadline());
    assert!(
        head.read_exact_page("predicate", &input.predicate, None, 4, &mut empty)
            .is_err()
    );
    let next = db
        .claim_field_maintenance_control(budget(), cancel.clone(), 1, 4096)
        .unwrap();
    let receipt = db
        .run_claim_field_maintenance_controlled("system", &next)
        .unwrap();
    assert_eq!(receipt.covered_versions, 3);
    assert_eq!(receipt.remaining_work, 9998);
    cancel.store(true, Ordering::Release);
    assert!(
        matches!(db.run_claim_field_maintenance_controlled("system",&next),Err(ClaimFieldRebuildError::Operation(e)) if e.code=="OPERATION_CANCELLED")
    );
    let page = old
        .read_exact_page("predicate", &input.predicate, None, 5, &mut budget())
        .unwrap();
    assert_eq!(page.ids, first.claim_ids);
    assert!(page.exhausted);
    let page = head
        .read_exact_page("predicate", &input.predicate, None, 5, &mut budget())
        .unwrap();
    let mut wanted = first.claim_ids;
    wanted.extend(second.claim_ids);
    wanted.sort();
    assert_eq!(page.ids, wanted);
    assert!(
        head.read_exact_page("unsupported", &input.predicate, None, 4, &mut budget())
            .is_err()
    );
}

#[test]
fn opt_in_warmup_pays_for_history_on_commit_and_reopen_but_never_waives_read_costs() {
    let root = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(root.path());
    config.claim_field_warmup_bytes = 4096;
    let db = Arc::new(Database::open(config.clone()).unwrap());
    let written = db
        .ingest("t", "one", crate::engine::tests::input())
        .unwrap();
    db.transition_claim(
        "t",
        &written.claim_ids[0],
        "expire",
        &ClaimTransitionRequest {
            expected_system_from: written.commit_seq,
            new_status: ClaimStatus::Expired,
            superseded_by: None,
            actor: "reviewer".into(),
            reason: "closed".into(),
        },
    )
    .unwrap();
    let read = |db: &Arc<Database>, work| {
        let mut limits = ResourceBudget::new(work, 1 << 20, budget().deadline());
        let history = db
            .freeze_claim_fields("t", Some(written.commit_seq), &limits)
            .unwrap();
        history.read_exact_page("subject", "entity:a", None, 16, &mut limits)
    };
    assert!(read(&db, 1).is_err());
    assert_eq!(read(&db, 2).unwrap().ids, written.claim_ids);
    drop(db);
    let db = Arc::new(Database::open(config.clone()).unwrap());
    assert_eq!(read(&db, 2).unwrap().ids, written.claim_ids);
    drop(db);
    config.claim_field_warmup_bytes = 1;
    let db = Arc::new(Database::open(config).unwrap());
    assert!(read(&db, 2).is_err());
    assert_eq!(read(&db, 3).unwrap().ids, written.claim_ids);
}
