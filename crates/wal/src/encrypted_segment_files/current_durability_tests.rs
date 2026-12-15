struct DurableCurrentFixture {
    root: RetainedControlConsumerRoot,
    config: WalConfig,
    governor: DeviceIoGovernor,
    memory: WalRecoveryMemory,
    provider: FakeProvider,
}

impl DurableCurrentFixture {
    fn new() -> Self {
        let (root, config, governor, memory, provider) = fixture();
        Self {
            root: RetainedControlConsumerRoot(Some(root)),
            config,
            governor,
            memory,
            provider,
        }
    }

    fn segments(&self) -> EncryptedSegmentFiles<'_> {
        EncryptedSegmentFiles::new(
            &self.root.path().join("wal"),
            &self.config,
            &self.governor,
            &self.memory,
            &self.provider,
            trusted_root(),
        )
        .unwrap()
    }

    fn active(
        &self,
    ) -> (
        CurrentSegmentWriter,
        EncryptedManifest,
        EncryptedManifestFiles<'_>,
    ) {
        let mut manifests = EncryptedManifestFiles::initialize(
            &self.root.path().join("wal"),
            &self.config,
            &self.governor,
            &self.memory,
            &self.provider,
            trusted_root(),
        )
        .unwrap();
        let mut current = self
            .segments()
            .create_current(seed(1), &Hooks::default())
            .unwrap();
        let expected = manifest(current.identity().clone());
        let receipt = manifests.publish(&expected, &Hooks::default()).unwrap();
        current.activate(&receipt).unwrap();
        (current, expected, manifests)
    }

    fn metadata(&self) -> u64 {
        self.governor
            .snapshot()
            .unwrap()
            .classes
            .values()
            .map(|class| class.metadata_admitted_total)
            .sum()
    }

    fn images(&self) -> (Vec<u8>, Vec<u8>) {
        let directory = self.root.path().join("wal");
        (
            std::fs::read(files::encrypted_segment_path(&directory, 1)).unwrap(),
            std::fs::read(files::encrypted_witness_path(&directory, 1)).unwrap(),
        )
    }
}

#[test]
fn durable_current_prefix_does_not_repeat_successful_append_syncs() {
    let f = DurableCurrentFixture::new();
    let segments = f.segments();
    let (mut current, _, _) = f.active();
    current
        .append(1, b"already durable", &Hooks::default())
        .unwrap();
    let images = f.images();
    let before = f.metadata();
    current
        .synchronize_before_rotation(segments.io(IoContext::commit_recovery()))
        .unwrap();
    eprintln!(
        "current-writer-size={} repeated-current-metadata={}",
        std::mem::size_of::<CurrentSegmentWriter>(),
        f.metadata() - before
    );
    assert_eq!(
        f.metadata() - before,
        0,
        "the successful append already synchronized this owned data/witness prefix"
    );
    assert_eq!(f.images(), images);
}

#[test]
fn durable_current_new_header_pair_already_has_both_file_and_directory_barriers() {
    let f = DurableCurrentFixture::new();
    let segments = f.segments();
    let (current, _, _) = f.active();
    let images = f.images();
    let before = f.metadata();
    current
        .synchronize_before_rotation(segments.io(IoContext::commit_recovery()))
        .unwrap();
    assert_eq!(f.metadata(), before);
    assert_eq!(f.images(), images);
}

#[test]
fn durable_current_unknown_prefix_keeps_the_two_original_syncs() {
    let f = DurableCurrentFixture::new();
    let segments = f.segments();
    let (mut current, _, _) = f.active();
    current
        .append(1, b"unknown durability", &Hooks::default())
        .unwrap();
    // An absent proof is conservative even when the underlying bytes are valid.
    current.prefix_synced = false;
    let images = f.images();
    let before = f.metadata();
    current
        .synchronize_before_rotation(segments.io(IoContext::commit_recovery()))
        .unwrap();
    assert_eq!(f.metadata() - before, 2);
    assert_eq!(f.images(), images);
}

#[test]
fn durable_current_cached_and_unknown_prefixes_preserve_original_expiry() {
    let f = DurableCurrentFixture::new();
    let (mut current, _, _) = f.active();
    current
        .append(1, b"original deadline", &Hooks::default())
        .unwrap();
    for known in [true, false] {
        current.prefix_synced = known;
        let images = f.images();
        let before = f.metadata();
        let io = WalIo::until(
            &f.governor,
            IoContext::commit_recovery(),
            Deadline::after(std::time::Duration::ZERO),
        );
        let error = current.synchronize_before_rotation(io).unwrap_err();
        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert!(error.message.contains("stage=current.sync"));
        assert_eq!(f.metadata(), before);
        assert_eq!(f.images(), images);
        assert!(!current.recovery_status().recovery_required);
    }
}

#[test]
fn durable_current_prewrite_refusal_preserves_proof_and_original_sequence_retry() {
    let f = DurableCurrentFixture::new();
    let segments = f.segments();
    let (mut current, _, _) = f.active();
    current.append(1, b"original", &Hooks::default()).unwrap();
    let images = f.images();
    let error = current
        .append_with_capacity(
            2,
            b"retry",
            &Hooks::default(),
            None,
            Some(Deadline::after(std::time::Duration::ZERO)),
        )
        .unwrap_err();
    assert_eq!(error.code, "DEADLINE_EXCEEDED");
    assert_eq!(f.images(), images);
    let before = f.metadata();
    current
        .synchronize_before_rotation(segments.io(IoContext::commit_recovery()))
        .unwrap();
    assert_eq!(f.metadata(), before);
    current.append(2, b"retry", &Hooks::default()).unwrap();
    let before = f.metadata();
    current
        .synchronize_before_rotation(segments.io(IoContext::commit_recovery()))
        .unwrap();
    assert_eq!(f.metadata(), before);
}

#[test]
fn durable_current_every_uncertain_append_refuses_rotation_without_reusing_proof() {
    for point in [
        FaultPoint::V4RecordWritten,
        FaultPoint::V4RecordFileSynced,
        FaultPoint::V4WitnessFrameWritten,
        FaultPoint::V4WitnessFrameSynced,
        FaultPoint::V4RecordBeforeInstall,
    ] {
        let f = DurableCurrentFixture::new();
        let segments = f.segments();
        let (mut current, expected, mut manifests) = f.active();
        current
            .append(1, b"before fault", &Hooks::default())
            .unwrap();
        let hooks = Hooks::default();
        hooks.controller.arm(point, 1, FaultAction::Error).unwrap();
        assert_eq!(
            current.append(2, b"uncertain", &hooks).unwrap_err().code,
            "INJECTED_IO_ERROR",
            "{point:?} must be reached"
        );
        assert!(!current.prefix_synced, "{point:?}");
        assert!(current.recovery_status().recovery_required, "{point:?}");
        let before = f.metadata();
        assert!(
            segments
                .rotate_current(current, &expected, &mut manifests, &Hooks::default())
                .is_err(),
            "{point:?}"
        );
        assert_eq!(f.metadata(), before, "{point:?}");
    }
}

#[test]
fn durable_current_rotation_keeps_original_sealed_bytes_and_two_generations_readable() {
    let f = DurableCurrentFixture::new();
    let segments = f.segments();
    let (mut current, expected, mut manifests) = f.active();
    current
        .append(1, b"first generation", &Hooks::default())
        .unwrap();
    let old = f.images();
    let (mut next, published) = segments
        .rotate_current(current, &expected, &mut manifests, &Hooks::default())
        .unwrap();
    assert_eq!(f.images(), old);
    assert_eq!(published.durable_head, 1);
    assert_eq!(published.sealed.len(), 1);
    next.append(2, b"second generation", &Hooks::default())
        .unwrap();
    drop(next);
    drop(manifests);
    let (_, reopened) = EncryptedManifestFiles::reopen(
        &f.root.path().join("wal"),
        &f.config,
        &f.governor,
        &f.memory,
        &f.provider,
        trusted_root(),
    )
    .unwrap();
    segments.verify_sealed(&reopened).unwrap();
    let recovered = segments.recover_current(&reopened).unwrap();
    assert_eq!(recovered.frames.len(), 1);
    assert_eq!(recovered.frames[0].commit_seq, 2);
    assert_eq!(recovered.frames[0].payload, b"second generation");
    assert_eq!(f.images(), old);
}
