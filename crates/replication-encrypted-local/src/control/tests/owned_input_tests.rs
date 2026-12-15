//! Original-inode contracts for fixed replication Control versions.

use std::os::unix::fs::MetadataExt;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use super::*;
use cognivium_replication_api::{ReplicaId, SourceId};

fn authenticate_original(
    control: &EncryptedSourceControl,
    input: &ControlFile,
    role: FixedControlRole,
) -> crate::framed_object::OpenedFixedObject {
    open_original(
        control,
        input,
        role,
        &control.storage.store.governor,
        &control.storage.store.memory,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap()
}

fn open_original(
    control: &EncryptedSourceControl,
    input: &ControlFile,
    role: FixedControlRole,
    governor: &DeviceIoGovernor,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<crate::framed_object::OpenedFixedObject> {
    let storage = &control.storage;
    let mut allowed = [""; MAX_ALLOWED_KEY_IDS];
    let allowed = storage.fill_allowed(&mut allowed).unwrap();
    let reader = GovernedReader::with_deadline(
        input.cursor(),
        governor.clone(),
        storage.store.context,
        deadline,
    );
    let opened = open_fixed_object(
        reader,
        storage.store.provider.as_ref(),
        allowed,
        storage.store.config.max_allowed_key_ids,
        fixed_control_identity(
            storage.store.database_id,
            storage.store.security_domain,
            role,
        )
        .unwrap(),
        storage.store.config.max_control_bytes,
        memory,
    )?;
    assert_eq!(opened.binding(), input.binding);
    Ok(opened)
}

fn with_source(
    run: impl FnOnce(
        &Path,
        &EncryptedSourceControl,
        &Arc<Provider>,
        &SharedMemoryBudget,
        &DeviceIoGovernor,
    ),
) {
    let root = tempfile::tempdir().unwrap();
    let result = catch_unwind(AssertUnwindSafe(|| {
        let provider = Arc::new(Provider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let (store, base) = open_store_with_base(root.path(), provider.clone(), memory.clone());
        let control = EncryptedSourceControl::initialize(
            store,
            vec![KEY_ID.into()],
            Digest::blake3(b"owned-input-boundaries"),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        run(root.path(), &control, &provider, &memory, &base);
        drop(control);
        assert_eq!(memory.usage().used, 0);
    }));
    if let Err(panic) = result {
        eprintln!("FAILED_CONTROL_INPUT_ROOT={}", root.keep().display());
        resume_unwind(panic);
    }
}

fn inode(path: &Path) -> (u64, u64) {
    let metadata = fs::metadata(path).unwrap();
    (metadata.dev(), metadata.ino())
}

fn readable_descriptors(identity: (u64, u64)) -> usize {
    fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(std::result::Result::ok)
        .filter(|entry| {
            let Ok(metadata) = fs::metadata(entry.path()) else {
                return false;
            };
            if (metadata.dev(), metadata.ino()) != identity {
                return false;
            }
            let Ok(info) =
                fs::read_to_string(Path::new("/proc/self/fdinfo").join(entry.file_name()))
            else {
                return false;
            };
            info.lines()
                .find_map(|line| line.strip_prefix("flags:\t"))
                .and_then(|flags| u32::from_str_radix(flags.trim(), 8).ok())
                .is_some_and(|flags| flags & 3 != 1)
        })
        .count()
}

fn original_control_lifecycle(reopen: bool) {
    let root = tempfile::tempdir().unwrap();
    let result = catch_unwind(AssertUnwindSafe(|| {
        let provider = Arc::new(Provider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let store = open_store(root.path(), provider.clone(), memory.clone());
        let hook = Digest::blake3(b"owned-control-input");
        let control = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            hook.clone(),
            seed(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        control
            .register_replica(
                ReplicaId::parse("original-input-replica").unwrap(),
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        let control = if reopen {
            drop(control);
            drop(store);
            let store = open_store(root.path(), provider, memory);
            EncryptedSourceControl::open(
                store,
                vec![KEY_ID.into()],
                hook,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap()
        } else {
            drop(store);
            control
        };
        let source_inode = inode(&root.path().join(SOURCE_FILE));
        let retention_inode = inode(&root.path().join(retention::RETENTION_FILE));
        let observed = (
            readable_descriptors(source_inode),
            readable_descriptors(retention_inode),
        );
        eprintln!("original_control_readable_fd_counts reopen={reopen} observed={observed:?}");
        assert_eq!(
            observed,
            (1, 1),
            "resident controls must keep their original readable File"
        );
        let old_source = control.state().unwrap();
        let old_retention = control.retention_state().unwrap();
        let clone = old_source.clone();
        assert_eq!(
            readable_descriptors(source_inode),
            1,
            "Arc clone must not open another FD"
        );
        let transition = ReplicationTermTransition {
            lineage_id: old_source.seed.lineage_id.clone(),
            previous_source_id: old_source.source_id.clone(),
            next_source_id: SourceId::parse("original-input-next-source").unwrap(),
            previous_term: old_source.term,
            next_term: old_source.term + 1,
            installed_head: old_source.exported_head,
            last_package_digest: old_source.last_package_digest.clone(),
            seed_digest: old_source.seed.canonical_digest(),
        };
        control
            .advance_term(&transition, Deadline::after(Duration::from_secs(30)))
            .unwrap();
        assert_ne!(inode(&root.path().join(SOURCE_FILE)), source_inode);
        assert_ne!(
            inode(&root.path().join(retention::RETENTION_FILE)),
            retention_inode
        );
        assert_eq!(
            (
                readable_descriptors(source_inode),
                readable_descriptors(retention_inode)
            ),
            (1, 1)
        );
        let opened =
            authenticate_original(&control, &old_source.0.source, FixedControlRole::SourceHead);
        let decoded = EncryptedSourceHead::decode_canonical(
            opened.plaintext(),
            [1; 16],
            [2; 16],
            &control.storage.hook_trust_snapshot_digest,
            &[KEY_ID],
            config(),
        )
        .unwrap();
        assert_eq!(decoded, old_source.0.head);
        drop(opened);
        let opened = authenticate_original(
            &control,
            old_retention.source_for_test(),
            FixedControlRole::RetentionHead,
        );
        let decoded = crate::control_model::EncryptedRetentionHead::decode_canonical_unbound(
            opened.plaintext(),
            [1; 16],
            [2; 16],
            config(),
        )
        .unwrap();
        assert_eq!(&decoded, old_retention.head());
        drop(opened);
        drop(old_source);
        assert_eq!(readable_descriptors(source_inode), 1);
        drop(clone);
        drop(old_retention);
        assert_eq!(
            (
                readable_descriptors(source_inode),
                readable_descriptors(retention_inode)
            ),
            (0, 0)
        );
    }));
    if let Err(panic) = result {
        eprintln!("FAILED_CONTROL_INPUT_ROOT={}", root.keep().display());
        resume_unwind(panic);
    }
}

#[test]
fn original_control_files_survive_publication_replacement_and_last_drop() {
    original_control_lifecycle(false);
}

#[test]
fn original_control_files_survive_reopen_replacement_and_last_drop() {
    original_control_lifecycle(true);
}

#[test]
fn original_control_cursor_is_independent_after_unlink_and_exposes_real_eof() {
    with_source(|root, control, _, _, _| {
        let state = control.state().unwrap();
        let input = &state.0.source;
        let named = root.join(SOURCE_FILE);
        let mut mutator = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&named)
            .unwrap();
        let expected = fs::read(&named).unwrap();
        let mut left = input.cursor();
        let mut right = input.cursor();
        let mut prefix = [0; 8];
        left.read_exact(&mut prefix).unwrap();
        assert_eq!(prefix, expected[..8]);
        // A shared File seek would move both cursors and fail these reads.
        right.seek(SeekFrom::End(-8)).unwrap();
        let mut suffix = [0; 8];
        right.read_exact(&mut suffix).unwrap();
        assert_eq!(suffix, expected[expected.len() - 8..]);
        left.read_exact(&mut prefix).unwrap();
        assert_eq!(prefix, expected[8..16]);
        assert!(right.seek(SeekFrom::Start(u64::MAX)).is_ok());
        assert!(right.seek(SeekFrom::Current(1)).is_err());
        fs::remove_file(&named).unwrap();
        drop(authenticate_original(
            control,
            input,
            FixedControlRole::SourceHead,
        ));
        mutator.seek(SeekFrom::End(0)).unwrap();
        mutator.write_all(&[1]).unwrap();
        assert!(
            open_original(
                control,
                input,
                FixedControlRole::SourceHead,
                &control.storage.store.governor,
                &control.storage.store.memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .is_err(),
            "an appended real byte cannot be hidden behind the captured binding"
        );
        mutator.set_len(expected.len() as u64 - 1).unwrap();
        assert!(
            open_original(
                control,
                input,
                FixedControlRole::SourceHead,
                &control.storage.store.governor,
                &control.storage.store.memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .is_err(),
            "a real short inode must fail complete authentication"
        );
        mutator.set_len(0).unwrap();
        mutator.seek(SeekFrom::Start(0)).unwrap();
        let mut damaged = expected;
        let last = damaged.len() - 1;
        damaged[last] ^= 1;
        mutator.write_all(&damaged).unwrap();
        assert!(
            open_original(
                control,
                input,
                FixedControlRole::SourceHead,
                &control.storage.store.governor,
                &control.storage.store.memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .is_err(),
            "original terminal ciphertext authentication must remain mandatory"
        );
    });
}

#[test]
fn original_control_reads_obey_existing_parent_io_and_expired_deadline() {
    with_source(|_, control, provider, memory, base| {
        let state = control.state().unwrap();
        let baseline = memory.usage().used;
        let input = &state.0.source;
        let pressure = memory.reserve(memory.usage().limit - baseline).unwrap();
        let clone = state.clone();
        let decrypts = provider.decrypts.load(Ordering::Relaxed);
        let error = open_original(
            control,
            input,
            FixedControlRole::SourceHead,
            &control.storage.store.governor,
            memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap_err();
        assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), decrypts);
        assert_eq!(memory.usage().used, memory.usage().limit);
        drop(clone);
        drop(pressure);
        assert_eq!(memory.usage().used, baseline);
        let (limited, observer) = base
            .observe_operation(
                memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1,
                    maximum_metadata_operations: 10_000,
                },
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        let error = open_original(
            control,
            input,
            FixedControlRole::SourceHead,
            &limited,
            memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap_err();
        assert_eq!(error.code, "IO_OPERATION_LIMIT");
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), decrypts);
        drop(limited);
        drop(observer);
        let error = open_original(
            control,
            input,
            FixedControlRole::SourceHead,
            &control.storage.store.governor,
            memory,
            Deadline::after(Duration::ZERO),
        )
        .unwrap_err();
        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), decrypts);
        assert_eq!(memory.usage().used, baseline);
        drop(authenticate_original(
            control,
            input,
            FixedControlRole::SourceHead,
        ));
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), decrypts + 1);
        assert_eq!(memory.usage().used, baseline);
    });
}
