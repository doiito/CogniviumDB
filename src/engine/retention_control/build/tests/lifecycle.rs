use super::*;

#[test]
fn native_registered_build_commits_verified_ready_with_actual_subject_without_activation() {
    let (_root, db) = fixture(true);
    let result = build(&db, "built").unwrap();
    assert_eq!(result.view().state, RetentionLifecycleState::Ready);
    assert_eq!(result.view().generation, 1);
    assert_eq!(result.view().commit_seq, 3);
    assert!(!result.view().idempotent_replay);
    let ready = record(&db);
    assert_eq!(ready.target_seq, CommitSeq(1));
    assert_eq!(ready.watermark.base_seq, CommitSeq(1));
    assert_eq!(ready.watermark.delta_seq, CommitSeq(1));
    assert!(ready.activated_at.is_none());
    let opened = open_base(&db, &ready);
    assert!(opened.verification.full_artifact);
    assert_eq!(opened.provider.watermark().base_seq, CommitSeq(1));
    let state = db.state.read().unwrap();
    let audit = state
        .delivery
        .audits
        .iter()
        .find(|event| event.commit_seq == 3)
        .unwrap();
    assert_eq!(audit.subject, "build-admin");
    assert_eq!(audit.action, "retention.generation.build");
    assert!(
        state
            .delivery
            .outbox
            .iter()
            .any(|event| event.commit_seq == 3 && event.event_type == "retention.generation.ready")
    );
    assert!(state.catalog.retention_catalog.active().unwrap().is_none());
    drop(state);
    let progress = result.progress();
    assert_eq!(progress.recovered_publication_bytes, 0);
    assert!(progress.io.unwrap().completed_write_bytes > 0);
    assert!(progress.remaining_candidates.unwrap() < request().maximum_candidates);
    assert!(progress.remaining_logical_io_bytes.unwrap() < request().maximum_logical_io_bytes);
    drop(result);
    assert_eq!(control_memory(&db).usage().used, 0);
}

#[test]
fn nonzero_head_with_empty_four_tables_builds_a_real_empty_ready_generation() {
    let (_root, db) = fixture(false);
    let result = build(&db, "empty").unwrap();
    let ready = record(&db);
    assert_eq!(result.view().commit_seq, 3);
    assert_eq!(
        ready
            .artifact
            .as_ref()
            .unwrap()
            .verification
            .checked_artifacts,
        0
    );
    assert_eq!(
        ready
            .artifact
            .as_ref()
            .unwrap()
            .verification
            .checked_dependencies,
        0
    );
    assert!(open_base(&db, &ready).verification.full_artifact);
}

#[test]
fn historical_target_after_business_commit_and_checkpoint_is_not_replaced_by_latest_head() {
    historical_target(None);
}

pub(super) fn historical_target(participants: Option<usize>) {
    let (_root, db) = fixture_with_sync(true, participants);
    db.upsert_resource("tenant", "later", &resource("later", true))
        .unwrap();
    db.checkpoint().unwrap();
    assert_eq!(db.metrics().unwrap().commit_seq, 3);
    let result = build(&db, "historical").unwrap();
    assert_eq!(result.view().commit_seq, 4);
    let ready = record(&db);
    assert_eq!(ready.target_seq, CommitSeq(1));
    let opened = open_base(&db, &ready);
    let due = opened
        .provider
        .due_artifacts(
            &cognivium_types::TenantId::parse("tenant").unwrap(),
            6000,
            None,
            10,
            &mut ResourceBudget::new(100, 1024 * 1024, Deadline::after(Duration::from_secs(5))),
        )
        .unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].artifact_id.as_str(), "original");
}

#[test]
fn business_writes_between_profile_publish_and_ready_do_not_change_fixed_source() {
    let (_root, db) = fixture(true);
    let manage = scope();
    let mut session = pending(&db, &manage, "interleaved");
    session.prepare().unwrap();
    let authority = session.source.as_ref().unwrap().authority().clone();
    db.upsert_resource("tenant", "middle", &resource("middle", true))
        .unwrap();
    session.publish().unwrap();
    db.upsert_resource("tenant", "last", &resource("last", true))
        .unwrap();
    let receipt = session.commit_ready().unwrap();
    assert_eq!(receipt.view().commit_seq, 5);
    assert_eq!(record(&db).artifact.unwrap().authority, authority);
    assert_eq!(authority.head, 1);
    drop(session);
    drop(receipt);
    assert_eq!(control_memory(&db).usage().used, 0);
}

#[test]
fn lost_publication_receipt_is_exactly_quarantined_and_rebuilt_at_original_target() {
    let (_root, db) = fixture(true);
    let manage = scope();
    let original_manifest = {
        let mut session = pending(&db, &manage, "recovered");
        session.prepare().unwrap();
        session.publish().unwrap();
        session.verified.as_ref().unwrap().manifest().clone()
    }; // Loss of volatile receipt, deliberately not labelled process crash.
    assert_eq!(record(&db).state, RetentionLifecycleState::Building);
    db.upsert_resource("tenant", "later", &resource("later", true))
        .unwrap();
    let rebuilt = build(&db, "recovered").unwrap();
    assert!(rebuilt.progress().recovered_publication_bytes > original_manifest.body.total_bytes);
    assert_eq!(
        record(&db).artifact.unwrap().manifest_digest,
        original_manifest.manifest_digest
    );
    assert_eq!(db.metrics().unwrap().commit_seq, 4);
}

#[test]
fn original_ready_receipt_replays_after_failed_discard_restart_and_backup_without_build_permit() {
    let (root, db) = fixture(true);
    let original = build(&db, "original-ready").unwrap().view().clone();
    fail(&db);
    let discard = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .prepare_failed_discard(&[Generation(1)], CommitSeq(5))
        .unwrap();
    retention_catalog_tests::commit(
        &db,
        "discard",
        crate::model::IntegrationOperation::DiscardFailedRetentionGenerations { discard },
    );
    assert_eq!(record(&db).state, RetentionLifecycleState::Reclaimed);
    let before = durable(&db);
    let permit = db.retention_runtime.try_admit_operation().unwrap();
    let replay = build(&db, "original-ready").unwrap();
    let mut expected = original;
    expected.idempotent_replay = true;
    assert_eq!(replay.view(), &expected);
    assert_eq!(replay.progress(), RetentionBuildProgress::default());
    assert_eq!(durable(&db), before);
    drop(replay);
    drop(permit);
    let backups = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backups.path().join("ready-replay");
    db.backup(&backup).unwrap();
    db.checkpoint().unwrap();
    drop(db);
    for path in [root.path(), backup.as_path()] {
        let db = Database::open(test_config::bounded_database_fixture(path)).unwrap();
        assert_eq!(build(&db, "original-ready").unwrap().view(), &expected);
        assert_eq!(db.metrics().unwrap().commit_seq, 5);
        db.verify().unwrap();
    }
}

#[test]
fn fresh_provider_build_exposes_physical_observation_but_replay_does_not_invent_one() {
    let (_root, db) = fixture(true);
    let fresh = build(&db, "physical-observation").unwrap();
    assert_eq!(
        fresh.progress().physical_observation,
        Some(Default::default())
    );
    drop(fresh);
    let replay = build(&db, "physical-observation").unwrap();
    assert!(replay.view().idempotent_replay);
    assert_eq!(replay.progress().physical_observation, None);
}
