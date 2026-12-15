use super::*;

#[test]
fn original_device_scope_has_exact_and_one_short_physical_read_boundaries() {
    use cognivium_resource_governor::{DeviceIoOperationLimits, DeviceIoOperationReceipt};
    fn run(db: &Database, maximum: u64) -> (Result<usize>, DeviceIoOperationReceipt) {
        let (memory, work) = accounts(65536, 1000000);
        let io = db
            .resource_governor
            .device_io()
            .observe_scoped_read_operation(
                db.resource_governor.retained_memory(),
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: maximum,
                    maximum_metadata_operations: 65536,
                },
                work.snapshot().unwrap().deadline,
            )
            .unwrap();
        let result = io.run(|| {
            Ok((|| {
                let head = db.metrics()?.commit_seq;
                let snapshot = db.storage.capture_authority(head, head)?;
                let mut cursor = snapshot.open_review_directory(&request(&memory, &work))?;
                let mut count = 0;
                while let Some(page) = cursor.next_page()? {
                    count += page.rows().len();
                }
                Ok(count)
            })())
        });
        let result = result.unwrap_or_else(|error| Err(work_error(error)));
        (result, io.seal().unwrap())
    }
    let root = tempfile::tempdir().unwrap();
    let mut config = test_config::bounded_database_fixture(root.path());
    config.storage.columnar.max_cached_row_group_bytes = 1;
    let db = Database::open(config).unwrap();
    db.ingest(
        "tenant-stream",
        "io",
        super::super::super::tests::input(0.7),
    )
    .unwrap();
    db.checkpoint().unwrap();
    let (result, receipt) = run(&db, 64 * 1024 * 1024);
    assert_eq!(result.unwrap(), 1);
    assert!(receipt.admitted_data_bytes > 1);
    let (exact, measured) = run(&db, receipt.admitted_data_bytes);
    assert_eq!(exact.unwrap(), 1);
    assert_eq!(measured.admitted_data_bytes, receipt.admitted_data_bytes);
    let (short, limited) = run(&db, receipt.admitted_data_bytes - 1);
    assert!(short.is_err());
    assert!(limited.admitted_data_bytes < receipt.admitted_data_bytes);
}

#[test]
fn actual_database_directory_is_payload_free_and_owned_across_promotion_backup_readonly() {
    let root = tempfile::tempdir().unwrap();
    let mut config = test_config::bounded_database_fixture(root.path());
    config.observation_quarantine.review_ttl = None;
    config.observation_quarantine.rejected_ttl = None;
    let db = Database::open(config.clone()).unwrap();
    let mut input = super::super::super::tests::input(0.7);
    input.text = "business-payload-must-not-be-read".repeat(1000);
    let created = db.ingest("tenant-stream", "one", input).unwrap();
    let before = super::super::super::super::read::observation_point_calls();
    let (memory, work) = accounts(65536, 1000000);
    let authority = db
        .storage
        .capture_authority(created.commit_seq, created.commit_seq)
        .unwrap();
    let mut r = request(&memory, &work);
    r.max_rows = 1;
    r.max_scanned_ids = 1;
    let mut pinned = authority.open_review_directory(&r).unwrap();
    // The durable directory does not trust the resident Observation catalog.
    db.state
        .write()
        .unwrap()
        .knowledge
        .observations
        .get_mut(&created.external_observation_id)
        .unwrap()
        .tenant_id = "untrusted-resident-metadata".into();
    let first = pinned.next_page().unwrap().unwrap();
    assert_eq!(
        first.rows().next().unwrap().id,
        created.external_observation_id
    );
    assert_eq!(
        first.rows().next().unwrap().status,
        ObservationStatus::ReviewRequired
    );
    assert_eq!(
        super::super::super::super::read::observation_point_calls(),
        before
    );
    // Restore metadata before exercising the normal writer's validator.
    db.state
        .write()
        .unwrap()
        .knowledge
        .observations
        .get_mut(&created.external_observation_id)
        .unwrap()
        .tenant_id = "tenant-stream".into();
    db.promote(
        "tenant-stream",
        &created.external_observation_id,
        "promote",
        &PromotionRequest {
            expected_commit_seq: created.commit_seq,
            reviewer: "reviewer".into(),
            reason: "accepted".into(),
        },
    )
    .unwrap();
    db.checkpoint().unwrap();
    assert!(pinned.next_page().unwrap().is_none());
    assert_eq!(first.rows().next().unwrap().commit_seq, created.commit_seq);
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("copy");
    db.backup(&backup).unwrap();
    drop(authority);
    drop(db);
    for path in [root.path(), backup.as_path()] {
        config.data_dir = path.to_path_buf();
        config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
        let readonly = Database::open(config.clone()).unwrap();
        let head = readonly.metrics().unwrap().commit_seq;
        let snapshot = readonly.storage.capture_authority(head, head).unwrap();
        r.status = ObservationStatus::Committed;
        assert_eq!(
            collect(&mut snapshot.open_review_directory(&r).unwrap())[0].0,
            created.external_observation_id
        );
    }
    drop(first);
    drop(pinned);
    drop(work);
    assert_eq!(memory.usage().used, 0);
}
