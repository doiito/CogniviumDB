//! Full original-input snapshot copy/reopen, resource and concurrency contracts.
mod durable_contracts;
mod retained_contracts;
use super::*;
use cognivium_common::{Deadline, positioned_io::PositionedRead};
use cognivium_resource_governor::{DeviceIoOperationLimits, stream_io::GovernedReader};
use std::io::{self, Read};
use std::sync::{Condvar, Mutex, mpsc};
use std::time::Duration;

#[test]
fn captured_physical_lengths_and_random_inventory_access_use_original_backends() {
    let root = FailureRoot::new();
    let (storage, _) = live(root.path(), Arc::new(TestProvider::new()));
    put(&storage, 1, b"original physical input");
    storage.flush_delta().unwrap();
    let captured = storage.capture_encrypted_backup_snapshot().unwrap();
    captured
        .source_io()
        .operation_deadline(Deadline::unbounded())
        .unwrap();
    let captured = captured.authenticate().unwrap();
    let expected: Vec<_> = captured
        .files()
        .map(|file| (file.name().as_str().to_owned(), file.bytes(), file.digest()))
        .collect();
    assert!(expected.len() > 2);
    for (index, expected) in expected.iter().enumerate().rev() {
        let file = captured.files().nth(index).unwrap();
        assert_eq!(
            (file.name().as_str(), file.bytes(), file.digest()),
            (expected.0.as_str(), expected.1, expected.2)
        );
        assert_eq!(file.pinned_source().physical_len().unwrap(), file.bytes());
    }
    let head = captured.files().next().unwrap();
    let original = fs::OpenOptions::new()
        .write(true)
        .open(root.path().join("base").join(head.name().as_str()))
        .unwrap();
    put(&storage, 2, b"later physical generation");
    storage.flush_delta().unwrap();
    assert_eq!(head.pinned_source().physical_len().unwrap(), head.bytes());
    original.set_len(2).unwrap();
    assert_eq!(head.pinned_source().physical_len().unwrap(), 2);
    assert_ne!(head.pinned_source().physical_len().unwrap(), head.bytes());
    let mut exhausted = captured.files();
    assert!(exhausted.nth(usize::MAX).is_none());
    assert_eq!(exhausted.len(), 0);
    assert!(exhausted.next().is_none());
}

fn live(root: &Path, provider: Arc<dyn KeyProvider>) -> (Arc<LocalStorage>, SharedMemoryBudget) {
    write_root(root);
    let config = LocalStorageConfig::default();
    let resources = StorageResources::isolated(&config).unwrap();
    let memory = resources.metadata_memory().clone();
    let storage = Arc::new(
        LocalStorage::initialize_empty_encrypted_writable_with_resources(
            root,
            config,
            resources,
            provider,
            trusted_root(),
        )
        .unwrap(),
    );
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    (storage, memory)
}

fn put(storage: &LocalStorage, seq: u64, payload: &[u8]) {
    let batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse("storage-snapshot-row").unwrap(),
            type_url: "snapshot.row".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: payload.to_vec(),
        }],
    };
    storage
        .publish(
            storage.prepare(&batch).unwrap(),
            CommitReceipt {
                commit_seq: CommitSeq(seq),
                durable_lsn: seq,
            },
        )
        .unwrap();
}

struct Input<'a> {
    source: &'a dyn PositionedRead,
    position: u64,
}
impl Read for Input<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let n = self.source.read_at(buffer, self.position)?;
        self.position += n as u64;
        Ok(n)
    }
}

fn copy(
    snapshot: &crate::AuthenticatedEncryptedStorageBackupSnapshot,
    source_root: &Path,
    target: &Path,
) -> io::Result<()> {
    fs::create_dir(target.join("base"))?;
    for name in ["FORMAT", "DATABASE_ID"] {
        fs::copy(source_root.join(name), target.join(name))?;
    }
    for file in snapshot.files() {
        let mut reader = GovernedReader::new(
            Input {
                source: file.pinned_source(),
                position: 0,
            },
            snapshot.source_io().clone(),
            cognivium_resource_governor::IoContext::bulk(),
        );
        let mut bytes = vec![0; usize::try_from(file.bytes()).unwrap()];
        reader.read_exact(&mut bytes)?;
        if reader.read(&mut [0; 1])? != 0 || *blake3::hash(&bytes).as_bytes() != file.digest() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "original physical input changed",
            ));
        }
        fs::write(target.join("base").join(file.name().as_str()), bytes)?;
    }
    Ok(())
}

fn reopen(root: &Path, provider: Arc<dyn KeyProvider>, head: u64, expected: &[u8]) {
    let config = LocalStorageConfig::default();
    let restored = LocalStorage::open_existing_encrypted_writable_with_resources(
        root,
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        trusted_root(),
    )
    .unwrap();
    restored
        .finish_encrypted_writable_replay_verified(CommitSeq(head))
        .unwrap();
    assert_eq!(restored.head().unwrap(), CommitSeq(head));
    assert_eq!(
        restored
            .snapshot(CommitSeq(head))
            .unwrap()
            .get(&ResourceId::parse("storage-snapshot-row").unwrap())
            .unwrap(),
        Some(expected.to_vec())
    );
}

#[test]
fn complete_storage_snapshot_copies_original_s_after_source_flush_and_both_slot_replacements() {
    let root = FailureRoot::new();
    let output = FailureRoot::new();
    let provider = Arc::new(TestProvider::new());
    let (storage, _) = live(root.path(), provider.clone());
    put(&storage, 1, b"at-original-S");
    storage.flush_delta().unwrap();
    let captured = storage.capture_encrypted_backup_snapshot().unwrap();
    assert_eq!(captured.durable_head(), CommitSeq(1));
    assert_eq!(captured.logical_head(), CommitSeq(1));
    for seq in 2..=4 {
        put(&storage, seq, b"later-source");
        storage.flush_delta().unwrap();
    }
    let snapshot = captured.authenticate().unwrap();
    assert_eq!(snapshot.durable_head(), CommitSeq(1));
    assert_eq!(storage.head().unwrap(), CommitSeq(4));
    assert_eq!(snapshot.files().len(), 3);
    copy(&snapshot, root.path(), output.path()).unwrap();
    reopen(output.path(), provider, 1, b"at-original-S");
}

#[test]
fn empty_and_unflushed_storage_caps_keep_physical_and_logical_heads_distinct() {
    let root = FailureRoot::new();
    let (storage, _) = live(root.path(), Arc::new(TestProvider::new()));
    let empty = storage
        .capture_encrypted_backup_snapshot()
        .unwrap()
        .authenticate()
        .unwrap();
    assert_eq!(empty.logical_head(), CommitSeq(0));
    assert_eq!(empty.durable_head(), CommitSeq(0));
    assert_eq!(empty.files().len(), 2);
    put(&storage, 1, b"unflushed");
    let snapshot = storage
        .capture_encrypted_backup_snapshot()
        .unwrap()
        .authenticate()
        .unwrap();
    assert_eq!(snapshot.logical_head(), CommitSeq(1));
    assert_eq!(snapshot.durable_head(), CommitSeq(0));
    assert_eq!(snapshot.files().len(), 2);
    assert_eq!(empty.logical_head(), CommitSeq(0));
}

#[test]
fn complete_snapshot_uses_original_control_and_data_after_visible_paths_are_replaced() {
    let root = FailureRoot::new();
    let output = FailureRoot::new();
    let provider = Arc::new(TestProvider::new());
    let (storage, _) = live(root.path(), provider.clone());
    put(&storage, 1, b"original-FD-content");
    storage.flush_delta().unwrap();
    let captured = storage.capture_encrypted_backup_snapshot().unwrap();
    for entry in fs::read_dir(root.path().join("base")).unwrap() {
        let p = entry.unwrap().path();
        let bytes = fs::metadata(&p).unwrap().len();
        fs::rename(&p, p.with_extension("original")).unwrap();
        fs::write(&p, vec![0x65; bytes as usize]).unwrap();
    }
    let snapshot = captured.authenticate().unwrap();
    copy(&snapshot, root.path(), output.path()).unwrap();
    reopen(output.path(), provider, 1, b"original-FD-content");
}

#[test]
fn snapshot_capture_original_parent_exact_one_short_and_zero_namespace_or_provider_work() {
    let root = FailureRoot::new();
    let provider = Arc::new(TestProvider::new());
    let (storage, memory) = live(root.path(), provider.clone());
    put(&storage, 1, b"capture-account");
    storage.flush_delta().unwrap();
    let baseline = memory.usage().used;
    let before = (
        provider.next.load(Ordering::SeqCst),
        provider.decrypted.load(Ordering::SeqCst),
    );
    let io = storage.device_io.snapshot().unwrap();
    let captured = storage.capture_encrypted_backup_snapshot().unwrap();
    let fee = memory.usage().used - baseline;
    assert!(fee > 0);
    assert_eq!(storage.device_io.snapshot().unwrap().classes, io.classes);
    assert_eq!(
        (
            provider.next.load(Ordering::SeqCst),
            provider.decrypted.load(Ordering::SeqCst)
        ),
        before
    );
    drop(captured);
    assert_eq!(memory.usage().used, baseline);
    let exact = memory
        .reserve(memory.usage().limit - baseline - fee)
        .unwrap();
    let captured = storage.capture_encrypted_backup_snapshot().unwrap();
    assert_eq!(memory.usage().used, memory.usage().limit);
    drop(captured);
    drop(exact);
    let short = memory
        .reserve(memory.usage().limit - baseline - fee + 1)
        .unwrap();
    assert_eq!(
        storage
            .capture_encrypted_backup_snapshot()
            .unwrap_err()
            .code,
        "STORAGE_MANIFEST_MEMORY"
    );
    assert_eq!(storage.device_io.snapshot().unwrap().classes, io.classes);
    assert_eq!(
        (
            provider.next.load(Ordering::SeqCst),
            provider.decrypted.load(Ordering::SeqCst)
        ),
        before
    );
    drop(short);
    assert_eq!(memory.usage().used, baseline);
}

#[test]
fn snapshot_metadata_authentication_retains_original_readonly_account_across_thread_transfer() {
    let root = FailureRoot::new();
    let output = FailureRoot::new();
    let (storage, memory) = live(root.path(), Arc::new(TestProvider::new()));
    put(&storage, 1, b"original-account");
    storage.flush_delta().unwrap();
    let baseline = memory.usage().used;
    let scope = storage
        .device_io
        .observe_scoped_read_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1024 * 1024,
                maximum_metadata_operations: 1,
            },
            Deadline::after(Duration::from_secs(5)),
        )
        .unwrap();
    let captured = scope
        .run(|| storage.capture_encrypted_backup_snapshot())
        .unwrap();
    assert_eq!(scope.receipt().unwrap().completed_data_bytes, 0);
    assert_eq!(scope.receipt().unwrap().metadata_operations, 0);
    let snapshot = std::thread::spawn(move || captured.authenticate())
        .join()
        .unwrap()
        .unwrap();
    let authenticated = scope.receipt().unwrap().completed_read_bytes;
    assert!(authenticated > 0);
    assert_eq!(
        snapshot
            .source_io()
            .capture_required_write_operation()
            .unwrap_err()
            .code,
        "IO_OPERATION_READ_ONLY"
    );
    let expected_copy = snapshot.files().map(|f| f.bytes()).sum::<u64>();
    copy(&snapshot, root.path(), output.path()).unwrap();
    assert_eq!(
        scope.receipt().unwrap().completed_read_bytes,
        authenticated + expected_copy
    );
    assert_eq!(scope.receipt().unwrap().metadata_operations, 0);
    assert_eq!(scope.receipt().unwrap().completed_write_bytes, 0);
    drop(snapshot);
    drop(scope);
    assert_eq!(memory.usage().used, baseline);
}

#[test]
fn complete_snapshot_one_byte_io_refuses_before_provider_and_releases_original_fee() {
    let root = FailureRoot::new();
    let provider = Arc::new(TestProvider::new());
    let (storage, memory) = live(root.path(), provider.clone());
    let baseline = memory.usage().used;
    let before = provider.decrypted.load(Ordering::SeqCst);
    let scope = storage
        .device_io
        .observe_scoped_read_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::after(Duration::from_secs(5)),
        )
        .unwrap();
    let cap = scope
        .run(|| storage.capture_encrypted_backup_snapshot())
        .unwrap();
    assert_eq!(cap.authenticate().err().unwrap().code, "IO_OPERATION_LIMIT");
    assert_eq!(provider.decrypted.load(Ordering::SeqCst), before);
    assert_eq!(scope.receipt().unwrap().completed_data_bytes, 0);
    drop(scope);
    assert_eq!(memory.usage().used, baseline);
}

#[test]
fn physical_copy_rejects_extra_eof_short_and_corrupt_original_data_inputs() {
    for damage in 0..3 {
        let root = FailureRoot::new();
        let output = FailureRoot::new();
        let (storage, _) = live(root.path(), Arc::new(TestProvider::new()));
        put(&storage, 1, b"physical-copy-integrity");
        storage.flush_delta().unwrap();
        let snapshot = storage
            .capture_encrypted_backup_snapshot()
            .unwrap()
            .authenticate()
            .unwrap();
        let row = snapshot.files().nth(2).unwrap();
        let path = root.path().join("base").join(row.name().as_str());
        let mut bytes = fs::read(&path).unwrap();
        match damage {
            0 => {
                bytes.pop();
            }
            1 => bytes.push(1),
            _ => {
                let i = bytes.len() - 1;
                bytes[i] ^= 1;
            }
        }
        fs::write(path, bytes).unwrap();
        assert!(copy(&snapshot, root.path(), output.path()).is_err());
    }
}

#[derive(Default)]
struct Gate {
    armed: bool,
    entered: bool,
    released: bool,
}
struct PausedProvider {
    inner: TestProvider,
    gate: Mutex<Gate>,
    changed: Condvar,
}
impl PausedProvider {
    fn new() -> Self {
        Self {
            inner: TestProvider::new(),
            gate: Mutex::new(Gate::default()),
            changed: Condvar::new(),
        }
    }
    fn release(&self) {
        self.gate.lock().unwrap().released = true;
        self.changed.notify_all();
    }
}
impl KeyProvider for PausedProvider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.inner.generate_data_key(key, context)
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        {
            let mut gate = self.gate.lock().unwrap();
            if gate.armed {
                gate.armed = false;
                gate.entered = true;
                self.changed.notify_all();
                while !gate.released {
                    gate = self.changed.wait(gate).unwrap();
                }
            }
        }
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

#[test]
fn complete_storage_authentication_pauses_actual_kms_without_blocking_independent_writes_and_readers()
 {
    let root = FailureRoot::new();
    let output = FailureRoot::new();
    let provider = Arc::new(PausedProvider::new());
    let (storage, _) = live(root.path(), provider.clone());
    put(&storage, 1, b"before-pause");
    storage.flush_delta().unwrap();
    let cap = storage.capture_encrypted_backup_snapshot().unwrap();
    provider.gate.lock().unwrap().armed = true;
    let authenticating = std::thread::spawn(move || cap.authenticate());
    let (gate, _) = provider
        .changed
        .wait_timeout_while(
            provider.gate.lock().unwrap(),
            Duration::from_secs(10),
            |g| !g.entered,
        )
        .unwrap();
    let entered = gate.entered;
    drop(gate);
    let (tx, rx) = mpsc::channel();
    let writing = storage.clone();
    let writer = std::thread::spawn(move || {
        put(&writing, 2, b"independent-write");
        tx.send(writing.head()).unwrap();
    });
    let (tx, read_rx) = mpsc::channel();
    let reading = storage.clone();
    let reading = std::thread::spawn(move || {
        tx.send(
            reading
                .snapshot(CommitSeq(1))
                .map(|s| s.get(&ResourceId::parse("storage-snapshot-row").unwrap())),
        )
        .unwrap();
    });
    let endpoint = Deadline::after(Duration::from_secs(5));
    let written = rx.recv_timeout(endpoint.remaining());
    let read = read_rx.recv_timeout(endpoint.remaining());
    provider.release();
    writer.join().unwrap();
    reading.join().unwrap();
    let snapshot = authenticating.join().unwrap().unwrap();
    assert!(entered);
    assert_eq!(written.unwrap().unwrap(), CommitSeq(2));
    assert_eq!(
        read.unwrap().unwrap().unwrap(),
        Some(b"before-pause".to_vec())
    );
    assert_eq!(snapshot.durable_head(), CommitSeq(1));
    copy(&snapshot, root.path(), output.path()).unwrap();
    reopen(output.path(), provider, 1, b"before-pause");
}
