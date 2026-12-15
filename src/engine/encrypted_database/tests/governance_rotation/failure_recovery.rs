//! Explicit diagnostic against a copied, selected original failed input.
use super::cases::EPOCH;
use super::*;
use std::sync::atomic::Ordering;

#[test]
#[ignore = "requires an explicitly selected preserved encrypted failure root copy"]
fn retained_failure_root_authenticates_exact_prefix_and_retries_original_remaining_batch() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    check_retained_reaper(258, 257, 1000);
}

#[test]
#[ignore = "requires the single-member key retry failure root copy"]
fn retained_single_reaper_key_retry_authenticates_prefix_and_expires_exactly_one() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    check_retained_reaper(2, 1, 1);
}

fn check_retained_reaper(seed_head: u64, members: usize, max_items: usize) {
    let evidence = std::env::current_dir()
        .unwrap()
        .join("target/verification/adr-0721");
    let root = std::path::PathBuf::from(
        std::env::var_os("COGNIVIUM_GOV_FAILURE_ROOT").expect("selected failure copy"),
    )
    .canonicalize()
    .unwrap();
    assert!(
        root.starts_with(evidence.canonicalize().unwrap()),
        "only the owned diagnostic copy may be opened writable"
    );
    let expected: u64 = std::env::var("COGNIVIUM_GOV_FAILURE_EXPECTED_HEAD")
        .unwrap()
        .parse()
        .unwrap();
    let final_head = seed_head + members.div_ceil(256) as u64;
    assert!((seed_head..=final_head).contains(&expected));
    let _clock = crate::engine::test_clock::ClockGuard::install(EPOCH + 1000);
    let provider = Arc::new(RotationProvider::default());
    let resources = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let db = EncryptedDatabase::open(config(&root), resources).unwrap();
    assert_head(&db, expected);
    let batch_size = crate::engine::observation_quarantine::maximum_batch_size(
        config(&root).storage.max_batch_rows,
    )
    .unwrap();
    assert_eq!(batch_size, 256);
    let (recovered, already) = db
        .runtime
        .test_observation_expiry_committed_prefix(seed_head, "tenant-a", EPOCH + 1000)
        .unwrap();
    assert_eq!(recovered, expected);
    assert_eq!(
        already,
        ((expected - seed_head) as usize * batch_size).min(members)
    );
    let request = ObservationQuarantineReapRequest {
        cutoff: Some(EPOCH + 1000),
        max_items,
        ..Default::default()
    };
    assert_eq!(request.deadline_ms, 1000);
    let started = std::time::Instant::now();
    let retry = db
        .runtime
        .reap_expired_observations("tenant-a", &request)
        .unwrap();
    let retry_us = started.elapsed().as_micros();
    assert_eq!(retry.reaped, members - already);
    assert!(!retry.deadline_exhausted);
    assert_head(&db, final_head);
    assert_eq!(
        db.runtime
            .test_observation_expiry_committed_prefix(seed_head, "tenant-a", EPOCH + 1000)
            .unwrap(),
        (final_head, members)
    );
    let counts = (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    );
    provider.forbidden.store(true, Ordering::SeqCst);
    let repeat = db
        .runtime
        .reap_expired_observations("tenant-a", &request)
        .unwrap();
    assert_eq!(
        (repeat.scanned, repeat.reaped, repeat.last_commit_seq),
        (0, 0, None)
    );
    assert_eq!(
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst)
        ),
        counts
    );
    assert_head(&db, final_head);
    drop(db);
    provider.forbidden.store(false, Ordering::SeqCst);
    let resources = DatabaseRuntime::default()
        .with_encryption_key_provider(provider.clone())
        .unwrap();
    let reopened = EncryptedDatabase::open(config(&root), resources).unwrap();
    assert_head(&reopened, final_head);
    assert_eq!(
        reopened
            .runtime
            .test_observation_expiry_committed_prefix(seed_head, "tenant-a", EPOCH + 1000)
            .unwrap(),
        (final_head, members)
    );
    eprintln!(
        "selected failure root={root:?} original_expected_head={expected} authenticated_reaped_prefix={already} retry_reaped={} final_head={final_head} retry_us={retry_us}",
        retry.reaped
    );
}
