use super::cases::EPOCH;
use super::*;
use std::sync::atomic::Ordering;

#[path = "reaper_diagnostics.rs"]
mod diagnostics;

#[test]
fn governance_actual_factory_rejects_original_five_specialized_semantic_operations_before_wal() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let shape = ShapeSetActivationRequest {
        generation: 1,
        expected_active_generation: None,
        actor: "schema-admin".into(),
        deadline_ms: 1000,
    };
    let ontology = OntologyActivationRequest {
        generation: 1,
        expected_active_generation: None,
        actor: "schema-admin".into(),
        deadline_ms: 1000,
    };
    let projection = ProjectionSetActivationRequest {
        generation: 1,
        expected_active_generation: None,
        actor: "schema-admin".into(),
        deadline_ms: 1000,
    };
    let mut records = vec![
        crate::engine::semantic::shape_set_activation_record(
            "tenant-a",
            "shape",
            "shape-key",
            &shape,
            1,
            1,
            None,
        ),
        crate::engine::semantic::ontology_activation_record(
            "tenant-a",
            "people",
            "ontology-key",
            &ontology,
            1,
            1,
            None,
        ),
        crate::engine::semantic::projection_set_activation_record(
            "tenant-a",
            "view",
            "projection-key",
            &projection,
            1,
            1,
            None,
        ),
    ];
    let memory = cognivium_common::SharedMemoryBudget::new(64 * 1024 * 1024);
    let deadline = cognivium_common::Deadline::after(Duration::from_secs(2));
    let ontology = OntologyRegistrationRequest {
        ontology_id: "people".into(),
        document: serde_json::json!({"axioms":[{"kind":"subclass","subject":"urn:Employee","object":"urn:Person"}]}),
        actor: "schema-admin".into(),
        deadline_ms: 1000,
    };
    let (record, _ontology_admission) = crate::engine::semantic::prepare_ontology_registration(
        "tenant-a",
        "ontology-register",
        &ontology,
        deadline,
        None,
        &memory,
    )
    .unwrap()
    .into_record("tenant-a", "ontology-register", &ontology, 1, 1, 1, None)
    .unwrap();
    records.push(record);
    let projection = ProjectionSetRegistrationRequest {
        projection_set_id: "view".into(),
        document: serde_json::json!({"rules":[{"rule_id":"person-v1","target_kind":"entity","fields":[{"source":"@id","target":"id","datatype":"iri","cardinality":"one"}]}]}),
        actor: "schema-admin".into(),
        deadline_ms: 1000,
    };
    let (record, _projection_admission) =
        crate::engine::semantic::prepare_projection_set_registration(
            "tenant-a",
            "projection-register",
            &projection,
            deadline,
            None,
            &memory,
        )
        .unwrap()
        .into_record(
            "tenant-a",
            "projection-register",
            &projection,
            1,
            1,
            1,
            None,
        )
        .unwrap();
    records.push(record);
    let counts = (
        f.provider.generates.load(Ordering::SeqCst),
        f.provider.decrypts.load(Ordering::SeqCst),
    );
    for record in records {
        assert!(
            matches!(f.db.runtime.test_governance_rejects_specialized_operation(&f.claim_id, record.operation), Err(Error::InvalidInput(ref message)) if message == "encrypted management transaction operation is not enabled")
        );
        assert_head(&f.db, 1);
    }
    assert_eq!(
        (
            f.provider.generates.load(Ordering::SeqCst),
            f.provider.decrypts.load(Ordering::SeqCst)
        ),
        counts
    );
}

fn large_expiry_fixture() -> (Fixture, ObservationQuarantineReapRequest, usize) {
    let _clock = crate::engine::test_clock::ClockGuard::install(EPOCH);
    let f = fixture();
    for i in 0..257 {
        let mut input = crate::engine::tests::input();
        input.subject = format!("entity:large-expiry:{i}");
        input.confidence = 0.7;
        assert_eq!(
            f.db.ingest("tenant-a", &format!("large-expiry-{i}"), input)
                .unwrap()
                .status,
            ObservationStatus::ReviewRequired
        );
    }
    let batch_size = crate::engine::observation_quarantine::maximum_batch_size(
        config(f._root.path()).storage.max_batch_rows,
    )
    .unwrap();
    assert!(batch_size <= 256);
    (
        f,
        ObservationQuarantineReapRequest {
            cutoff: Some(EPOCH + 1000),
            max_items: 1000,
            ..Default::default()
        },
        batch_size,
    )
}

#[test]
fn governance_reaper_crosses_original_batch_limit_and_repeats_empty_without_keys_or_commits() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let (f, request, batch_size) = large_expiry_fixture();
    if !diagnostics::enabled() {
        return run_large_reaper(&f, request, batch_size);
    }
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run_large_reaper(&f, request, batch_size)
    }));
    if let Err(payload) = result {
        // Release actual owners before preserving this isolated failure root.
        // The original panic and every positive assertion remain unchanged.
        let Fixture {
            db,
            provider,
            _root,
            ..
        } = f;
        drop(db);
        drop(provider);
        let retained = _root.keep();
        eprintln!("governance-large-reaper retained_failure_root={retained:?}");
        std::panic::resume_unwind(payload);
    }
}

fn run_large_reaper(f: &Fixture, request: ObservationQuarantineReapRequest, batch_size: usize) {
    let _clock = crate::engine::test_clock::ClockGuard::install(EPOCH + 1000);
    let head = f.db.commit_seq().unwrap();
    let io_before = f.db.metrics().map(|m| m.device_io);
    let calls_before = (
        f.provider.generates.load(Ordering::SeqCst),
        f.provider.decrypts.load(Ordering::SeqCst),
    );
    let native = diagnostics::Sampler::start();
    let started = std::time::Instant::now();
    let outcome = f.db.runtime.reap_expired_observations("tenant-a", &request);
    let api_elapsed = started.elapsed();
    if let Some(native) = native {
        eprintln!(
            "governance-large-reaper diagnostic_api_elapsed_us={} native={:?}",
            api_elapsed.as_micros(),
            native.finish()
        );
    }
    let result = outcome.unwrap_or_else(|error| {
                let after = f.db.metrics().map(|m| {
                    (m.wal_head, m.storage_head, m.state_head, m.transaction_memory.used, m.device_io)
                });
                let calls_after = (
                    f.provider.generates.load(Ordering::SeqCst),
                    f.provider.decrypts.load(Ordering::SeqCst),
                );
                panic!("governance-large-reaper phase=reap original_deadline_ms={} elapsed_ms={} original_head={head} batch_size={batch_size} calls_before={calls_before:?} calls_after={calls_after:?} io_before={io_before:?} after={after:?} error={error:?}", request.deadline_ms, api_elapsed.as_millis());
            });
    assert_eq!((result.scanned, result.reaped), (257, 257));
    assert!(!result.deadline_exhausted);
    assert!(result.authority_validation_bytes > 0);
    assert_head(&f.db, head + 257usize.div_ceil(batch_size) as u64);
    let counts = (
        f.provider.generates.load(Ordering::SeqCst),
        f.provider.decrypts.load(Ordering::SeqCst),
    );
    f.provider.forbidden.store(true, Ordering::SeqCst);
    let repeat =
        f.db.runtime
            .reap_expired_observations("tenant-a", &request)
            .unwrap();
    assert_eq!(
        (repeat.scanned, repeat.reaped, repeat.last_commit_seq),
        (0, 0, None)
    );
    assert_eq!(
        (
            f.provider.generates.load(Ordering::SeqCst),
            f.provider.decrypts.load(Ordering::SeqCst)
        ),
        counts
    );
    assert_head(&f.db, head + 257usize.div_ceil(batch_size) as u64);
}

#[test]
fn governance_reaper_second_chunk_uses_the_original_default_endpoint_and_retry_keeps_first_commit()
{
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let (f, request, batch_size) = large_expiry_fixture();
    let head = f.db.commit_seq().unwrap();
    f.provider.arm(Call::Generate, 5);
    let writing = f.db.clone();
    let original = request.clone();
    let writer = std::thread::spawn(move || {
        let _clock = crate::engine::test_clock::ClockGuard::install(EPOCH + 1000);
        writing
            .runtime
            .reap_expired_observations("tenant-a", &original)
    });
    if !f.provider.wait() {
        f.provider.release();
        panic!("second chunk provider not reached: {:?}", writer.join());
    }
    std::thread::sleep(Duration::from_secs(1));
    f.provider.release();
    let result = writer.join().unwrap();
    assert!(matches!(result, Err(Error::DeadlineExceeded)), "{result:?}");
    assert_head(&f.db, head + 1);
    let _clock = crate::engine::test_clock::ClockGuard::install(EPOCH + 1000);
    let io_before_retry = f.db.metrics().map(|m| m.device_io);
    let retry_started = std::time::Instant::now();
    let retry =
        f.db.runtime
            .reap_expired_observations("tenant-a", &request)
            .unwrap_or_else(|error| {
                let after = f.db.metrics().map(|m| {
                    (m.wal_head, m.storage_head, m.state_head, m.transaction_memory.used, m.device_io)
                });
                panic!("governance-second-chunk phase=retry original_deadline_ms={} elapsed_ms={} original_head={head} expected_retry_head={} batch_size={batch_size} io_before={io_before_retry:?} after={after:?} error={error:?}", request.deadline_ms, retry_started.elapsed().as_millis(), head + 1);
            });
    assert_eq!(retry.reaped, 257 - batch_size);
    assert!(!retry.deadline_exhausted);
    assert_head(&f.db, head + 257usize.div_ceil(batch_size) as u64);
}
