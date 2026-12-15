use super::*;

fn binding<'a>(
    digest: &'a Digest,
    authority: &'a RetentionAuthorityBinding,
    verification: &'a RetentionVerificationReport,
) -> RetentionArtifactOpenBinding<'a> {
    RetentionArtifactOpenBinding {
        manifest_digest: digest,
        total_bytes: 32,
        authority,
        verification,
    }
}

#[test]
fn loader_uses_original_key_deadline_and_work_ledger_and_returns_a_verified_provider() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let factory = factory(&memory, "p", Mode::Opened(returned::Case::Valid));
    let registry = registry(&memory, factory.clone());
    let descriptor = descriptor("p");
    let store = store(&descriptor);
    let digest = Digest::blake3(b"manifest");
    let authority = RetentionAuthorityBinding {
        head: 3,
        source_digest: Digest::blake3(b"authority"),
    };
    let proof = proof();
    let deadline = Deadline::after(Duration::from_secs(30));
    let mut work = ResourceBudget::new(100, 100, deadline);
    let baseline = memory.usage().used;
    let opened = registry
        .prepare_open(request(&descriptor))
        .unwrap()
        .open_with_range_loader(
            binding(&digest, &authority, &proof),
            &mut work,
            |key, expected, ledger| {
                assert_eq!(key, &store.manifest.body.seed.key);
                assert_eq!(expected, &digest);
                assert_eq!(ledger.deadline(), deadline);
                ledger.consume_candidates(3)?;
                ledger.consume_io(7)?;
                store.open_range(key, expected)
            },
        )
        .unwrap();
    assert_eq!(
        (
            work.remaining_candidates(),
            work.remaining_io_bytes(),
            work.deadline()
        ),
        (97, 93, deadline)
    );
    assert_eq!(store.calls.load(Ordering::Relaxed), 1);
    assert_eq!(factory.calls.load(Ordering::Relaxed), 2);
    assert!(opened.verification.full_artifact);
    assert_eq!(memory.usage().used, baseline + 128);
    drop(opened);
    assert_eq!(memory.usage().used, baseline);
}

#[test]
fn exhausted_parent_expired_endpoint_and_invalid_binding_do_not_invoke_loader() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let registry = registry(&memory, factory(&memory, "p", Mode::Normal));
    let descriptor = descriptor("p");
    let digest = Digest::blake3(b"manifest");
    let authority = RetentionAuthorityBinding {
        head: 3,
        source_digest: Digest::blake3(b"authority"),
    };
    let proof = proof();
    let baseline = memory.usage().used;
    for case in 0..3 {
        let prepared = registry.prepare_open(request(&descriptor)).unwrap();
        let held = (case == 0).then(|| memory.reserve(memory.available_bytes()).unwrap());
        let mut work = ResourceBudget::new(
            100,
            100,
            if case == 1 {
                Deadline::after(Duration::ZERO)
            } else {
                Deadline::unbounded()
            },
        );
        let mut expected = binding(&digest, &authority, &proof);
        if case == 2 {
            expected.total_bytes = 0;
        }
        let result = prepared
            .open_with_range_loader(expected, &mut work, |_, _, _| panic!("loader must not run"));
        assert!(result.is_err());
        drop(held);
        assert_eq!(memory.usage().used, baseline);
    }
}

#[test]
fn loader_errors_and_unwind_refund_preparation_without_refunding_spent_work() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let factory = factory(&memory, "p", Mode::Normal);
    let registry = registry(&memory, factory.clone());
    let descriptor = descriptor("p");
    let digest = Digest::blake3(b"manifest");
    let authority = RetentionAuthorityBinding {
        head: 3,
        source_digest: Digest::blake3(b"authority"),
    };
    let proof = proof();
    let baseline = memory.usage().used;
    for unwind in [false, true] {
        let prepared = registry.prepare_open(request(&descriptor)).unwrap();
        let mut work = ResourceBudget::new(100, 100, Deadline::unbounded());
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            prepared.open_with_range_loader(
                binding(&digest, &authority, &proof),
                &mut work,
                |_, _, ledger| {
                    ledger.consume_candidates(3)?;
                    ledger.consume_io(7)?;
                    if unwind {
                        panic!("original loader unwind");
                    }
                    Err(StableError::new("LOADER_REFUSED", "test refusal"))
                },
            )
        }));
        if unwind {
            assert!(result.is_err());
        } else {
            assert_eq!(result.unwrap().unwrap_err().code, "LOADER_REFUSED");
        }
        assert_eq!(
            (work.remaining_candidates(), work.remaining_io_bytes()),
            (97, 93)
        );
        assert_eq!(memory.usage().used, baseline);
    }
    assert_eq!(factory.calls.load(Ordering::Relaxed), 2);
}

#[test]
fn loader_cannot_enlarge_or_replace_the_callers_original_ledger() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let factory = factory(&memory, "p", Mode::Normal);
    let registry = registry(&memory, factory.clone());
    let descriptor = descriptor("p");
    let store = store(&descriptor);
    let digest = Digest::blake3(b"manifest");
    let authority = RetentionAuthorityBinding {
        head: 3,
        source_digest: Digest::blake3(b"authority"),
    };
    let proof = proof();
    let baseline = memory.usage().used;
    for case in 0..3 {
        let deadline = Deadline::after(Duration::from_secs(30));
        let prepared = registry.prepare_open(request(&descriptor)).unwrap();
        let mut work = ResourceBudget::new(100, 100, deadline);
        let error = prepared
            .open_with_range_loader(
                binding(&digest, &authority, &proof),
                &mut work,
                |key, digest, ledger| {
                    *ledger = ResourceBudget::new(
                        if case == 0 { 101 } else { 100 },
                        if case == 1 { 101 } else { 100 },
                        if case == 2 {
                            Deadline::unbounded()
                        } else {
                            deadline
                        },
                    );
                    store.open_range(key, digest)
                },
            )
            .unwrap_err();
        assert_eq!(error.code, "RETENTION_OPEN_CONTRACT");
        assert_eq!(
            (
                work.remaining_candidates(),
                work.remaining_io_bytes(),
                work.deadline()
            ),
            (0, 0, deadline)
        );
        assert_eq!(memory.usage().used, baseline);
    }
    assert_eq!(factory.calls.load(Ordering::Relaxed), 3);
}

#[test]
fn loaded_logical_identity_drift_never_reaches_the_algorithm() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let factory = factory(&memory, "p", Mode::Normal);
    let registry = registry(&memory, factory.clone());
    let descriptor = descriptor("p");
    let digest = Digest::blake3(b"manifest");
    let authority = RetentionAuthorityBinding {
        head: 3,
        source_digest: Digest::blake3(b"authority"),
    };
    let proof = proof();
    let baseline = memory.usage().used;
    for case in 0..8 {
        let mut store = store(&descriptor);
        match case {
            0 => store.manifest.manifest_digest = Digest::blake3(b"foreign"),
            1 => store.manifest.body.seed.key.generation = Generation(2),
            2 => store.manifest.body.seed.provider = ProviderId::parse("foreign").unwrap(),
            3 => store.manifest.body.seed.descriptor_digest = Digest::blake3(b"foreign"),
            4 => store.manifest.body.seed.config_digest = Digest::blake3(b"foreign"),
            5 => store.manifest.body.seed.watermark.base_seq = CommitSeq(4),
            6 => store.manifest.body.seed.watermark.delta_seq = CommitSeq(4),
            _ => store.manifest.body.total_bytes = 33,
        }
        let error = registry
            .prepare_open(request(&descriptor))
            .unwrap()
            .open_with_range_loader(
                binding(&digest, &authority, &proof),
                &mut ResourceBudget::new(100, 100, Deadline::unbounded()),
                |key, digest, _| store.open_range(key, digest),
            )
            .unwrap_err();
        assert_eq!(error.code, "RETENTION_OPEN_CONTRACT");
        assert_eq!(memory.usage().used, baseline);
    }
    assert_eq!(factory.calls.load(Ordering::Relaxed), 8);
}
