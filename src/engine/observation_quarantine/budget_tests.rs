//! Original real selector, with an observer at actual business deserialization.
use super::*;
use cognivium_common::SharedMemoryBudget;

#[test]
fn observation_original_point_work_bounds_payload_before_decoder_and_charges_exact_real_frame() {
    let f = fixture();
    let snapshot = authority::AuthorityRepository::capture_authority(&f.db.storage, 1, 1).unwrap();
    let memory =
        f.db.resource_governor
            .retained_memory()
            .child(16 * 1024 * 1024);
    let payload = f.object_bytes + authority::OBSERVATION_FRAME_BYTES;
    let deadline = Deadline::after(Duration::from_secs(30));
    let mut short = cognivium_common::ResourceBudget::new(1, payload as u64 - 1, deadline);
    let mut called = false;
    let before = authority::observation_decode_calls();
    let result =
        snapshot.observation_admitted("tenant", &f.id, payload, &mut short, &mut |bytes| {
            called = true;
            memory.reserve(bytes).map_err(storage_error)
        });
    assert!(
        matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "BUDGET_EXCEEDED")
    );
    assert!(!called);
    assert_eq!(authority::observation_decode_calls(), before);
    assert_eq!(short.remaining_io_bytes(), payload as u64 - 1);
    let mut exact = cognivium_common::ResourceBudget::new(1, payload as u64, deadline);
    let parts = snapshot
        .observation_admitted("tenant", &f.id, payload, &mut exact, &mut |bytes| {
            memory.reserve(bytes).map_err(storage_error)
        })
        .unwrap();
    let owner = parts.1;
    let observation = parts.0;
    assert_eq!(observation.id, f.id);
    assert_eq!(exact.remaining_io_bytes(), 0);
    drop(observation);
    drop(owner);
    assert_eq!(memory.usage().used, 0);
}

struct ReadFixture {
    db: Database,
    id: String,
    expiry: TimestampMillis,
    object_bytes: usize,
    _directory: tempfile::TempDir,
}
fn fixture() -> ReadFixture {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(short_ttl_config(directory.path())).unwrap();
    let receipt = db
        .ingest("tenant", "expiry-bound", input(0.7, None))
        .unwrap();
    let observation = db
        .test_current_observation(&receipt.external_observation_id)
        .unwrap();
    let expiry = observation.quarantine.as_ref().unwrap().expires_at;
    let object_bytes = serde_json::to_vec(&observation).unwrap().len();
    ReadFixture {
        db,
        id: receipt.external_observation_id,
        expiry,
        object_bytes,
        _directory: directory,
    }
}
fn select(
    f: &ReadFixture,
    memory: &SharedMemoryBudget,
    object_bytes: usize,
) -> Result<super::super::selector::CandidatePage> {
    let request = ObservationQuarantineReapRequest {
        cutoff: Some(f.expiry),
        max_items: 1,
        max_authority_validation_bytes: object_bytes,
        ..ObservationQuarantineReapRequest::default()
    };
    super::super::ExpirySelectionContext::new(
        &f.db.config,
        memory,
        &f.db.storage,
        1,
        std::time::Instant::now(),
    )
    .capture("tenant", f.expiry, None, &request)?
    .scan()
}

#[test]
fn expiry_exact_original_object_bytes_include_recheck_and_never_refill_for_another_chunk() {
    let f = fixture();
    let memory =
        f.db.resource_governor
            .retained_memory()
            .child(16 * 1024 * 1024);
    let short = select(&f, &memory, f.object_bytes - 1);
    assert!(matches!(short, Err(Error::Backpressure { .. })));
    assert_eq!(memory.usage().used, 0);
    let exact = select(&f, &memory, f.object_bytes).unwrap();
    assert_eq!(exact.work.validated_bytes(), f.object_bytes);
    drop(exact);
    assert_eq!(memory.usage().used, 0);
    let mut page = select(&f, &memory, f.object_bytes * 2).unwrap();
    let authority = authority::AuthorityRepository::capture_authority(&f.db.storage, 1, 1).unwrap();
    let selected = super::super::current_expiry_transitions(
        authority.as_ref(),
        "tenant",
        f.expiry,
        &page.candidates,
        &mut page.work,
    )
    .unwrap();
    assert_eq!(
        (selected.transitions.len(), selected.concurrent_skips),
        (1, 0)
    );
    assert_eq!(page.work.validated_bytes(), f.object_bytes * 2);
    drop(selected);
    let before = authority::observation_decode_calls();
    assert!(matches!(
        super::super::current_expiry_transitions(
            authority.as_ref(),
            "tenant",
            f.expiry,
            &page.candidates,
            &mut page.work
        ),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(authority::observation_decode_calls(), before);
    drop(page);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn expiry_original_request_endpoint_prevents_recheck_io_and_refunds_after_unwind() {
    let f = fixture();
    let memory =
        f.db.resource_governor
            .retained_memory()
            .child(16 * 1024 * 1024);
    let mut page = select(&f, &memory, f.object_bytes * 2).unwrap();
    let authority = authority::AuthorityRepository::capture_authority(&f.db.storage, 1, 1).unwrap();
    let original = page.work.deadline();
    std::thread::sleep(Duration::from_millis(1_010));
    let before = (
        authority::observation_decode_calls(),
        authority::observation_point_calls(),
    );
    assert!(matches!(
        super::super::current_expiry_transitions(
            authority.as_ref(),
            "tenant",
            f.expiry,
            &page.candidates,
            &mut page.work
        ),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(page.work.deadline(), original);
    assert_eq!(
        (
            authority::observation_decode_calls(),
            authority::observation_point_calls()
        ),
        before
    );
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _actual_original_page = page;
            panic!("cancel original expiry work");
        }))
        .is_err()
    );
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn expiry_native_original_parent_has_exact_peak_short_and_aggregate_pressure_boundaries() {
    let f = fixture();
    let parent = f.db.resource_governor.retained_memory();
    let calibration = parent.child(16 * 1024 * 1024);
    let page = select(&f, &calibration, f.object_bytes * 2).unwrap();
    let peak = calibration.usage().peak;
    assert!(peak > 0);
    drop(page);
    assert_eq!(calibration.usage().used, 0);
    let short = parent.child(peak - 1);
    assert!(matches!(
        select(&f, &short, f.object_bytes * 2),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(short.usage().used, 0);
    let exact = parent.child(peak);
    let page = select(&f, &exact, f.object_bytes * 2).unwrap();
    drop(page);
    assert_eq!(exact.usage().used, 0);
    let usage = parent.usage();
    let held = parent.reserve(usage.limit - usage.used - peak + 1).unwrap();
    assert!(matches!(
        select(&f, &exact, f.object_bytes * 2),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(exact.usage().used, 0);
    drop(held);
    drop(select(&f, &exact, f.object_bytes * 2).unwrap());
    assert_eq!(exact.usage().used, 0);
}

#[test]
fn expiry_original_selector_refuses_oversized_authority_before_any_observation_decode() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(short_ttl_config(directory.path())).unwrap();
    let mut source = input(0.7, None);
    source.text = "authority decode must be admitted first ".repeat(256);
    let receipt = db.ingest("tenant", "oversized-expiry", source).unwrap();
    let expiry = db.state.read().unwrap().knowledge.observations[&receipt.external_observation_id]
        .quarantine
        .as_ref()
        .unwrap()
        .expires_at;
    let request = ObservationQuarantineReapRequest {
        cutoff: Some(expiry),
        max_items: 1,
        max_authority_validation_bytes: 1,
        ..ObservationQuarantineReapRequest::default()
    };
    let before = authority::observation_decode_calls();
    let result = db.select_observation_expiry_candidates(
        "tenant",
        expiry,
        None,
        &request,
        std::time::Instant::now(),
    );
    assert!(matches!(result, Err(Error::Backpressure { .. })));
    assert_eq!(
        authority::observation_decode_calls(),
        before,
        "original authority byte cap must refuse before recursive Observation deserialization"
    );
    assert_eq!(db.metrics().unwrap().commit_seq, receipt.commit_seq);
}

#[test]
fn expiry_original_deadline_precedes_page_memory_admission_after_lock_wait() {
    let f = fixture();
    let request = ObservationQuarantineReapRequest {
        cutoff: Some(f.expiry),
        max_items: 1,
        deadline_ms: 1_000,
        ..ObservationQuarantineReapRequest::default()
    };
    let expired = std::time::Instant::now() - Duration::from_secs(2);
    let retained = f.db.resource_governor.retained_memory();
    let exhausted = retained.child(0);
    let available = retained.child(16 * 1024 * 1024);
    let capture = |memory: &SharedMemoryBudget,
                   started,
                   request: &ObservationQuarantineReapRequest| {
        super::super::ExpirySelectionContext::new(&f.db.config, memory, &f.db.storage, 1, started)
            .capture("tenant", f.expiry, None, request)
    };
    let calls = || {
        (
            authority::observation_decode_calls(),
            authority::observation_point_calls(),
        )
    };
    let before = calls();
    for memory in [&available, &exhausted] {
        assert!(matches!(
            capture(memory, expired, &request),
            Err(Error::DeadlineExceeded)
        ));
        assert_eq!(
            memory.usage().peak,
            0,
            "expired request reserved page memory"
        );
    }
    assert!(matches!(
        capture(&exhausted, std::time::Instant::now(), &request),
        Err(Error::Backpressure { ref code, .. }) if code == "OBSERVATION_EXPIRY_MEMORY"
    ));
    let invalid = ObservationQuarantineReapRequest {
        max_items: 0,
        ..request.clone()
    };
    assert!(matches!(
        capture(&exhausted, expired, &invalid),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(calls(), before);
    let page = capture(&available, std::time::Instant::now(), &request)
        .unwrap()
        .scan()
        .unwrap();
    assert_eq!(page.scanned, 1);
    drop(page);
    assert_eq!(available.usage().used, 0);
}

#[test]
fn expiry_prepared_original_endpoint_returns_deadline_instead_of_corruption_before_range_io() {
    let f = fixture();
    let memory =
        f.db.resource_governor
            .retained_memory()
            .child(16 * 1024 * 1024);
    let request = ObservationQuarantineReapRequest {
        cutoff: Some(f.expiry),
        max_items: 1,
        ..ObservationQuarantineReapRequest::default()
    };
    let prepared = super::super::ExpirySelectionContext::new(
        &f.db.config,
        &memory,
        &f.db.storage,
        1,
        std::time::Instant::now(),
    )
    .capture("tenant", f.expiry, None, &request)
    .unwrap();
    std::thread::sleep(Duration::from_millis(1_010));
    let before = (
        authority::observation_decode_calls(),
        authority::observation_point_calls(),
    );
    let result = prepared.scan();
    assert!(
        matches!(result, Err(Error::DeadlineExceeded)),
        "expired caller-owned range endpoint must be a request deadline, not corrupt data"
    );
    assert_eq!(
        (
            authority::observation_decode_calls(),
            authority::observation_point_calls()
        ),
        before
    );
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn expiry_real_schedule_byte_refusal_is_backpressure_before_authority_decode() {
    let f = fixture();
    let memory =
        f.db.resource_governor
            .retained_memory()
            .child(16 * 1024 * 1024);
    let request = ObservationQuarantineReapRequest {
        cutoff: Some(f.expiry),
        max_items: 1,
        max_schedule_materialized_bytes: 1,
        ..ObservationQuarantineReapRequest::default()
    };
    let before = authority::observation_decode_calls();
    let result = super::super::ExpirySelectionContext::new(
        &f.db.config,
        &memory,
        &f.db.storage,
        1,
        std::time::Instant::now(),
    )
    .capture("tenant", f.expiry, None, &request)
    .unwrap()
    .scan();
    assert!(
        matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "OBSERVATION_EXPIRY_LIMIT")
    );
    assert_eq!(authority::observation_decode_calls(), before);
    assert_eq!(memory.usage().used, 0);
}
