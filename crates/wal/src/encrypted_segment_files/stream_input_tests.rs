// Input ownership is independent of the original decoding protocol.
struct RetainedStreamFixture(Option<AppendPreflightFixture>);

impl RetainedStreamFixture {
    fn new() -> Self {
        Self(Some(AppendPreflightFixture::new(Hooks::default())))
    }
}

impl Drop for RetainedStreamFixture {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let f = self.0.take().unwrap();
            eprintln!(
                "retained_wal_stream_failure_root={}",
                f.root.keep().display()
            );
        }
    }
}

fn stream_identity(f: &AppendPreflightFixture) -> SegmentIdentity {
    EncryptedManifestFiles::reopen(
        &f.root.path().join("wal"),
        &f.config,
        &f.governor,
        &f.memory,
        f.provider.as_ref(),
        trusted_root(),
    )
    .unwrap()
    .1
    .current
}

#[test]
fn fixed_input_replays_original_prefix_after_real_append_and_rotation() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime
        .append_without_rotation(b"captured-prefix")
        .unwrap();
    let identity = stream_identity(f);
    let directory = f.root.path().join("wal");
    let data = std::fs::File::open(files::encrypted_segment_path(&directory, identity.id)).unwrap();
    let witness =
        std::fs::File::open(files::encrypted_witness_path(&directory, identity.id)).unwrap();
    let data_bytes = data.metadata().unwrap().len();
    let witness_bytes = witness.metadata().unwrap().len();
    f.runtime.append_without_rotation(b"later-suffix").unwrap();
    let ready = f
        .runtime
        .capture_prepared_freeze()
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap()
        .authenticate_parent()
        .unwrap();
    f.runtime.publish_authenticated_freeze(ready).unwrap();
    assert_eq!(f.runtime.head(), 2);
    let segments = EncryptedSegmentFiles::new(
        &directory,
        &f.config,
        &f.governor,
        &f.memory,
        f.provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    let before = f.memory.snapshot().memory.used;
    let calls = f.provider.decrypts.load(Ordering::SeqCst);
    let observed = segments
        .observe_witness_stream(
            &identity,
            WitnessTailMode::Strict,
            &mut witness.take(witness_bytes),
            witness_bytes,
        )
        .unwrap();
    assert_eq!(observed.chain.latest.commit_seq, 1);
    assert!(observed.repair_file.is_none());
    let mut frames = Vec::new();
    let scanned = segments
        .scan_segment_stream(
            &identity,
            Some(observed.chain),
            &mut |frame| {
                frames.push(frame);
                Ok(())
            },
            TailMode::Strict,
            &mut data.take(data_bytes),
            data_bytes,
        )
        .unwrap();
    assert_eq!(scanned.next_commit_seq, 2);
    assert_eq!(scanned.observed_bytes, data_bytes);
    assert_eq!(scanned.file_digest, observed.chain.latest.file_digest);
    assert!(scanned.repair_file.is_none());
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].commit_seq, 1);
    assert_eq!(frames[0].payload, b"captured-prefix");
    assert_eq!(f.provider.decrypts.load(Ordering::SeqCst) - calls, 2);
    assert_eq!(segments.namespace.snapshot().verified_opens, 0);
    assert!(f.memory.snapshot().memory.used > before);
    drop(frames);
    assert_eq!(f.memory.snapshot().memory.used, before);
}

#[test]
fn original_read_handles_decode_after_both_visible_paths_are_replaced() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append_without_rotation(b"original").unwrap();
    let identity = stream_identity(f);
    let directory = f.root.path().join("wal");
    let data_path = files::encrypted_segment_path(&directory, identity.id);
    let witness_path = files::encrypted_witness_path(&directory, identity.id);
    let mut data = std::fs::File::open(&data_path).unwrap();
    let mut witness = std::fs::File::open(&witness_path).unwrap();
    let data_bytes = data.metadata().unwrap().len();
    let witness_bytes = witness.metadata().unwrap().len();
    for path in [&data_path, &witness_path] {
        let replacement = path.with_extension("replacement");
        std::fs::write(&replacement, b"foreign-visible-file").unwrap();
        std::fs::rename(replacement, path).unwrap();
    }
    let segments = EncryptedSegmentFiles::new(
        &directory,
        &f.config,
        &f.governor,
        &f.memory,
        f.provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert!(segments.read_witness(&identity).is_err());
    let observed = segments
        .observe_witness_stream(
            &identity,
            WitnessTailMode::Strict,
            &mut witness,
            witness_bytes,
        )
        .unwrap();
    let mut frames = Vec::new();
    let recovered = segments
        .scan_segment_stream(
            &identity,
            Some(observed.chain),
            &mut |frame| {
                frames.push(frame);
                Ok(())
            },
            TailMode::Strict,
            &mut data,
            data_bytes,
        )
        .unwrap();
    assert_eq!(recovered.next_commit_seq, 2);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].payload, b"original");
    assert!(observed.repair_file.is_none() && recovered.repair_file.is_none());
    assert_eq!(std::fs::read(data_path).unwrap(), b"foreign-visible-file");
    assert_eq!(
        std::fs::read(witness_path).unwrap(),
        b"foreign-visible-file"
    );
}

#[test]
fn stream_short_bounds_and_extra_eof_never_bless_a_different_current_or_witness() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append_without_rotation(b"original").unwrap();
    let identity = stream_identity(f);
    let directory = f.root.path().join("wal");
    let data = std::fs::read(files::encrypted_segment_path(&directory, identity.id)).unwrap();
    let witness = std::fs::read(files::encrypted_witness_path(&directory, identity.id)).unwrap();
    let segments = EncryptedSegmentFiles::new(
        &directory,
        &f.config,
        &f.governor,
        &f.memory,
        f.provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    let expected_witness = segments.read_witness(&identity).unwrap();
    let before = f.memory.snapshot().memory.used;
    for (kind, original) in [(false, &data), (true, &witness)] {
        for mutation in 0..4 {
            let mut bytes = original.clone();
            let mut declared = bytes.len() as u64;
            match mutation {
                0 => {
                    bytes.pop();
                }
                1 => {
                    bytes.pop();
                    declared -= 1;
                }
                2 => bytes.push(0),
                3 => {
                    let last = bytes.len() - 1;
                    bytes[last] ^= 1;
                }
                _ => unreachable!(),
            }
            let mut input = std::io::Cursor::new(bytes);
            let result = if kind {
                segments
                    .observe_witness_stream(
                        &identity,
                        WitnessTailMode::Strict,
                        &mut input,
                        declared,
                    )
                    .map(|_| ())
            } else {
                segments
                    .scan_segment_stream(
                        &identity,
                        Some(expected_witness),
                        &mut |_| Ok(()),
                        TailMode::Strict,
                        &mut input,
                        declared,
                    )
                    .map(|_| ())
            };
            assert!(result.is_err(), "witness={kind}, mutation={mutation}");
            assert_eq!(f.memory.snapshot().memory.used, before);
        }
    }
}

#[test]
fn readonly_stream_cannot_return_namespace_repair_authority_for_partial_tails() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append_without_rotation(b"original").unwrap();
    let identity = stream_identity(f);
    let directory = f.root.path().join("wal");
    let data_path = files::encrypted_segment_path(&directory, identity.id);
    let witness_path = files::encrypted_witness_path(&directory, identity.id);
    let data = std::fs::read(&data_path).unwrap();
    let witness = std::fs::read(&witness_path).unwrap();
    for path in [&data_path, &witness_path] {
        std::fs::OpenOptions::new()
            .append(true)
            .open(path)
            .unwrap()
            .write_all(&[0x55; 3])
            .unwrap();
    }
    let files_before = f.files();
    let segments = EncryptedSegmentFiles::new(
        &directory,
        &f.config,
        &f.governor,
        &f.memory,
        f.provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    let witness_stream = segments
        .observe_witness_stream(
            &identity,
            WitnessTailMode::RepairIncomplete,
            &mut std::io::Cursor::new(
                &files_before[witness_path.file_name().unwrap().to_str().unwrap()],
            ),
            (witness.len() + 3) as u64,
        )
        .unwrap();
    assert!(witness_stream.repair_file.is_none());
    assert_eq!(witness_stream.complete_bytes, witness.len() as u64);
    let stream = segments
        .scan_segment_stream(
            &identity,
            Some(witness_stream.chain),
            &mut |_| Ok(()),
            TailMode::RepairIncomplete,
            &mut std::io::Cursor::new(
                &files_before[data_path.file_name().unwrap().to_str().unwrap()],
            ),
            (data.len() + 3) as u64,
        )
        .unwrap();
    assert!(stream.repair_file.is_none());
    assert_eq!(stream.observed_bytes, data.len() as u64);
    let path_witness = segments
        .observe_witness(&identity, WitnessTailMode::RepairIncomplete)
        .unwrap();
    assert!(path_witness.repair_file.is_some());
    let path_current = segments
        .scan_segment_with_mode(
            &identity,
            Some(path_witness.chain),
            &mut |_| Ok(()),
            TailMode::RepairIncomplete,
        )
        .unwrap();
    assert!(path_current.repair_file.is_some());
    assert_eq!(f.files(), files_before);
}

#[test]
fn original_scoped_read_budget_refuses_before_input_or_provider_and_refunds_scratch() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append_without_rotation(b"original").unwrap();
    let identity = stream_identity(f);
    let directory = f.root.path().join("wal");
    let witness = std::fs::read(files::encrypted_witness_path(&directory, identity.id)).unwrap();
    let segments = EncryptedSegmentFiles::new(
        &directory,
        &f.config,
        &f.governor,
        &f.memory,
        f.provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    let observer_memory = cognivium_common::SharedMemoryBudget::new(
        cognivium_resource_governor::OPERATION_OBSERVER_MEMORY_BYTES,
    );
    let scope = f
        .governor
        .observe_scoped_read_operation(
            &observer_memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::after(std::time::Duration::from_secs(5)),
        )
        .unwrap();
    let before = f.memory.snapshot().memory.used;
    let calls = f.provider.decrypts.load(Ordering::SeqCst);
    let mut input = std::io::Cursor::new(&witness);
    let error = scope
        .run(|| {
            segments.observe_witness_stream(
                &identity,
                WitnessTailMode::Strict,
                &mut input,
                witness.len() as u64,
            )
        })
        .err()
        .expect("original source byte budget must refuse the read");
    assert_eq!(error.code, "IO_OPERATION_LIMIT");
    assert_eq!(input.position(), 0);
    assert_eq!(f.provider.decrypts.load(Ordering::SeqCst), calls);
    assert_eq!(f.memory.snapshot().memory.used, before);
    let receipt = scope.receipt().unwrap();
    assert_eq!(receipt.completed_read_bytes, 0);
    assert_eq!(receipt.admitted_data_bytes, 0);
    drop(scope);
    assert_eq!(observer_memory.usage().used, 0);
}

struct ExpireStreamRead<R> {
    reader: R,
    deadline: Deadline,
    calls: usize,
}

impl<R: Read> Read for ExpireStreamRead<R> {
    fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
        self.calls += 1;
        let bytes = self.reader.read(output)?;
        while self.deadline.check().is_ok() {
            std::thread::yield_now();
        }
        Ok(bytes)
    }
}

#[test]
fn original_stream_deadline_rejects_late_input_before_any_key_or_followup_read() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append_without_rotation(b"original").unwrap();
    let identity = stream_identity(f);
    let directory = f.root.path().join("wal");
    let witness = std::fs::read(files::encrypted_witness_path(&directory, identity.id)).unwrap();
    let deadline = Deadline::after(std::time::Duration::from_secs(2));
    let segments = EncryptedSegmentFiles::new_until(
        &directory,
        &f.config,
        &f.governor,
        &f.memory,
        f.provider.as_ref(),
        trusted_root(),
        deadline,
    )
    .unwrap();
    let before = f.memory.snapshot().memory.used;
    let calls = f.provider.decrypts.load(Ordering::SeqCst);
    let mut input = ExpireStreamRead {
        reader: std::io::Cursor::new(&witness),
        deadline,
        calls: 0,
    };
    let error = segments
        .observe_witness_stream(
            &identity,
            WitnessTailMode::Strict,
            &mut input,
            witness.len() as u64,
        )
        .err()
        .expect("late input must not produce a successful witness observation");
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    assert!(error.retryable);
    assert_eq!(input.calls, 1);
    assert_eq!(f.provider.decrypts.load(Ordering::SeqCst), calls);
    assert_eq!(f.memory.snapshot().memory.used, before);
}
