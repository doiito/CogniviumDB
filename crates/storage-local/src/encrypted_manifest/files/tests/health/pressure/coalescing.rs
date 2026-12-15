//! Real pressure continuation must coalesce the original hard source layout.
use super::*;

struct Root(Option<tempfile::TempDir>);
impl Root {
    fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }
    fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_original_pressure_coalescing_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

fn changes(value: u8, bytes: usize) -> MutationBatch {
    let mut input = batch(value, bytes);
    input.mutations[0].resource_id = ResourceId::parse("original-pressure-shared-key").unwrap();
    input
}

#[test]
fn original_pressure_ticket_coalesces_eight_sources_and_freezes_once_before_admitting_tenth_batch()
{
    let root = Root::new();
    let database = root.path().join("database");
    fs::create_dir(&database).unwrap();
    let config = LocalStorageConfig::default();
    assert_eq!(config.compaction_fan_in, 4);
    assert_eq!(config.range_source_hard_limit, 8);
    assert_eq!(config.l0_hard_runs, 16);
    let provider = Arc::new(PausedProvider::new());
    let resources = StorageResources::isolated(&config).unwrap();
    let metadata = resources.metadata_memory().clone();
    let storage = super::super::storage(&database, resources, provider.clone());
    for value in 1..=8_u8 {
        let input = changes(value, 8);
        publish(&storage, storage.prepare(&input).unwrap(), u64::from(value));
        assert!(storage.flush_delta().unwrap());
    }
    let id = changes(1, 8).mutations.remove(0).resource_id;
    let original = storage.snapshot(CommitSeq(8)).unwrap();
    let backup = storage.capture_encrypted_backup_snapshot().unwrap();
    let ninth = changes(9, 64 * 1024);
    let input = changes(10, 8);
    // Persist the exact unflushed/pending payloads beside the test database.
    fs::write(
        root.path().join("committed-nine.payload"),
        &ninth.mutations[0].payload,
    )
    .unwrap();
    fs::write(
        root.path().join("pending-ten.payload"),
        &input.mutations[0].payload,
    )
    .unwrap();
    publish(&storage, storage.prepare(&ninth).unwrap(), 9);
    let before = storage.maintenance_snapshot().unwrap();
    assert_eq!(before.range_sources.peak, 8);
    assert_eq!(before.freezes_total, 8);
    assert_eq!(before.compactions_total, 0);
    assert_eq!(before.logical_head, CommitSeq(9));
    assert_eq!(before.durable_delta_watermark, CommitSeq(8));
    let usage = storage.delta_budget.usage();
    let held = storage
        .delta_budget
        .reserve(usage.limit - usage.used - 1)
        .unwrap();
    let calls = provider.calls.load(Ordering::SeqCst);
    let ticket = match storage.prepare_encrypted_commit(&input, None).unwrap() {
        EncryptedPrepare::Pressure(ticket) => ticket,
        EncryptedPrepare::Admitted(_) => panic!("the original held Delta account must refuse"),
    };
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert!(
        !storage
            .encrypted_operational_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    let resumed = storage.resume_encrypted_prepare(*ticket, &input, None);
    assert!(
        resumed.is_ok(),
        "original pressure ticket must coalesce before its only freeze, keeping caps/account/batch: {resumed:?}"
    );
    let write = resumed.unwrap();
    assert_eq!(write.commit_seq(), CommitSeq(10));
    let admitted = storage.maintenance_snapshot().unwrap();
    assert_eq!(admitted.logical_head, CommitSeq(9));
    assert_eq!(admitted.durable_delta_watermark, CommitSeq(9));
    assert_eq!(admitted.freezes_total, 9);
    assert_eq!(admitted.compactions_total, 1);
    assert!(admitted.prepared_write_pending);
    assert!(admitted.range_sources.peak <= config.range_source_hard_limit);
    assert!(storage.is_write_healthy());
    assert_eq!(original.get(&id).unwrap(), Some(vec![8; 8]));
    publish(&storage, write, 10);
    let committed = storage.encrypted_operational_snapshot().unwrap();
    assert_eq!(committed.logical_head, CommitSeq(10));
    assert_eq!(committed.durable_delta_watermark, CommitSeq(9));
    assert!(!committed.prepared_write_pending);
    for value in 1..=10_u8 {
        assert_eq!(
            storage
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(vec![value; if value == 9 { 64 * 1024 } else { 8 }])
        );
    }
    let captured = backup.authenticate().unwrap();
    assert_eq!(
        (captured.logical_head(), captured.durable_head()),
        (CommitSeq(8), CommitSeq(8))
    );
    for file in captured.files() {
        let mut digest = blake3::Hasher::new();
        let mut offset = 0;
        let mut buffer = [0_u8; 8192];
        while offset < file.bytes() {
            let count = usize::try_from((file.bytes() - offset).min(buffer.len() as u64)).unwrap();
            let read = file
                .pinned_source()
                .read_at(&mut buffer[..count], offset)
                .unwrap();
            assert!(read > 0 && read <= count);
            digest.update(&buffer[..read]);
            offset += u64::try_from(read).unwrap();
        }
        assert_eq!(*digest.finalize().as_bytes(), file.digest());
    }
    drop(captured);
    drop(original);
    drop(held);
    drop(storage);
    assert_eq!(metadata.usage().used, 0);
}
