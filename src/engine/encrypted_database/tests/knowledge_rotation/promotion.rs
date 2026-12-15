use super::*;

fn request(f: &Fixture) -> PromotionRequest {
    PromotionRequest {
        expected_commit_seq: f.seed.commit_seq,
        reviewer: "original-reviewer".into(),
        reason: "reviewed evidence".into(),
    }
}
fn promote(f: &Fixture, key: &str) -> Result<IngestResponse> {
    f.db.promote(
        "tenant-seed",
        &f.seed.external_observation_id,
        key,
        &request(f),
    )
}

#[test]
fn promotion_rotation_every_provider_stage_releases_host_and_storage_and_refuses_old_plan() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for (call, offsets) in [(Call::Generate, 1..=4), (Call::Decrypt, 1..=6)] {
        for offset in offsets {
            let f = fixture_with_status(ObservationStatus::ReviewRequired);
            f.provider.arm(call, offset);
            let writing = f.db.clone();
            let id = f.seed.external_observation_id.clone();
            let request = request(&f);
            let first = std::thread::spawn(move || {
                writing.promote("tenant-seed", &id, "paused-promotion", &request)
            });
            if !f.provider.wait() {
                f.provider.release();
                panic!(
                    "promotion pause not reached ({call:?}/{offset}): {:?}",
                    first.join()
                );
            }
            let independent = f.db.clone();
            let (sender, receiver) = mpsc::channel();
            let second = std::thread::spawn(move || {
                let pending = independent
                    .metrics()
                    .map(|m| m.storage.prepared_write_pending);
                let committed = independent.ingest(
                    "tenant-independent",
                    "advance",
                    crate::engine::tests::input(),
                );
                let _ = sender.send((pending, committed));
            });
            let concurrent = receiver.recv_timeout(Duration::from_secs(5));
            f.provider.release();
            let second_done = second.join();
            let first_done = first.join();
            second_done.unwrap();
            let original = first_done.unwrap();
            let (pending, committed) =
                concurrent.expect("promotion kept Engine or Storage admission");
            assert!(!pending.unwrap());
            assert_eq!(committed.unwrap().commit_seq, 2);
            assert!(
                matches!(original, Err(Error::Backpressure { .. })),
                "{call:?}/{offset}: {original:?}"
            );
            assert_head(&f.db, 2);
        }
    }
}

#[test]
fn promotion_rotation_local_commit_replay_reopen_and_original_tenant_version_checks() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture_with_status(ObservationStatus::ReviewRequired);
    f.provider.forbid_after_decrypt.store(
        f.provider.decrypts.load(Ordering::SeqCst) + 6,
        Ordering::SeqCst,
    );
    let response = promote(&f, "promote").unwrap();
    assert_eq!(response.status, ObservationStatus::Committed);
    assert_eq!(response.commit_seq, 2);
    assert!(f.provider.forbidden.load(Ordering::SeqCst));
    assert!(promote(&f, "promote").unwrap().idempotent_replay);
    assert_head(&f.db, 2);
    let f = reopen(f);
    assert!(promote(&f, "promote").unwrap().idempotent_replay);
    assert!(matches!(
        f.db.promote(
            "other-tenant",
            &f.seed.external_observation_id,
            "foreign",
            &request(&f)
        ),
        Err(Error::NotFound)
    ));
    assert!(matches!(
        promote(&f, "wrong-version"),
        Err(Error::Conflict(_))
    ));
    assert_head(&f.db, 2);
}

#[test]
fn promotion_rotation_key_failures_and_provider_unwind_refund_then_retry_same_request() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for (call, offsets) in [(Call::Generate, 1..=4), (Call::Decrypt, 1..=6)] {
        for offset in offsets {
            let f = fixture_with_status(ObservationStatus::ReviewRequired);
            let pointer = std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap();
            let (counter, denial) = match call {
                Call::Generate => (&f.provider.generates, &f.provider.deny_generate),
                Call::Decrypt => (&f.provider.decrypts, &f.provider.deny_decrypt),
            };
            denial.store(counter.load(Ordering::SeqCst) + offset, Ordering::SeqCst);
            assert!(promote(&f, "retry").is_err(), "{call:?}/{offset}");
            assert_head(&f.db, 1);
            assert_eq!(
                std::fs::read(f._root.path().join("wal/MANIFEST.head")).unwrap(),
                pointer
            );
            denial.store(0, Ordering::SeqCst);
            assert_eq!(promote(&f, "retry").unwrap().commit_seq, 2);
            let f = reopen(f);
            assert!(promote(&f, "retry").unwrap().idempotent_replay);
            assert_head(&f.db, 2);
        }
    }
    let f = fixture_with_status(ObservationStatus::ReviewRequired);
    f.provider.panic_generate.store(
        f.provider.generates.load(Ordering::SeqCst) + 1,
        Ordering::SeqCst,
    );
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| promote(&f, "unwind"))).is_err()
    );
    assert_head(&f.db, 1);
    f.provider.panic_generate.store(0, Ordering::SeqCst);
    assert_eq!(promote(&f, "unwind").unwrap().commit_seq, 2);
    assert_head(&f.db, 2);
}

#[test]
fn promotion_rotation_keeps_its_original_thirty_second_endpoint_across_provider_pause() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture_with_status(ObservationStatus::ReviewRequired);
    f.provider.arm(Call::Generate, 1);
    let db = f.db.clone();
    let id = f.seed.external_observation_id.clone();
    let request = request(&f);
    let first = std::thread::spawn(move || db.promote("tenant-seed", &id, "expired", &request));
    if !f.provider.wait() {
        f.provider.release();
        panic!(
            "original30s promotion pause not reached: {:?}",
            first.join()
        );
    }
    std::thread::sleep(Duration::from_secs(30));
    f.provider.release();
    let outcome = first.join().unwrap();
    assert!(
        matches!(outcome, Err(Error::DeadlineExceeded)),
        "{outcome:?}"
    );
    assert_head(&f.db, 1);
    assert_eq!(promote(&f, "expired").unwrap().commit_seq, 2);
    assert_head(&f.db, 2);
}
