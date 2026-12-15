use super::*;

#[test]
fn prepared_catalog_roots_cannot_cross_owner_accounts() {
    let mut accepted = Vec::new();
    for shared_parent in [true, false] {
        let first = SharedMemoryBudget::new(128 * 1024 * 1024);
        let second = if shared_parent {
            first.clone()
        } else {
            SharedMemoryBudget::new(128 * 1024 * 1024)
        };
        let source = PolicyCatalog::with_parent(&first);
        let mut target = PolicyCatalog::with_parent(&second);
        let record = record("tenant-a", 1, None, 1);
        let admission = source.prepare(&record).unwrap();
        if target.apply(admission, &record).is_ok() {
            accepted.push(shared_parent);
        }
    }
    assert!(
        accepted.is_empty(),
        "foreign catalog roots accepted; shared_parent={accepted:?}"
    );
}

#[test]
fn exact_document_byte_limit_round_trips_and_one_byte_over_is_rejected() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let admin = principal("tenant-a", "admin-a", true);
    let mut req = request("tenant-a", 1, None, "admin-a");
    req.document.extend(std::iter::repeat_n(
        ' ',
        cognivium_policy::MAXIMUM_POLICY_BYTES - req.document.len(),
    ));
    assert_eq!(req.document.len(), cognivium_policy::MAXIMUM_POLICY_BYTES);
    db.publish_object_policy(&admin, "maximum", &req).unwrap();
    assert_eq!(
        db.current_object_policy(&admin, 30_000)
            .unwrap()
            .document()
            .len(),
        cognivium_policy::MAXIMUM_POLICY_BYTES
    );
    req.document.push(' ');
    assert!(matches!(
        db.publish_object_policy(&admin, "excessive", &req),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(db.state.read().unwrap().commit_seq, 1);
}

#[test]
fn complete_catalog_cardinality_is_supported_and_next_tenant_is_rejected() {
    let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
    let mut catalog = PolicyCatalog::with_parent(&memory);
    for index in 0..MAXIMUM_TENANTS {
        let record = record(&format!("tenant-{index}"), 1, None, index as u64 + 1);
        let ready = catalog.prepare(&record).unwrap();
        catalog.apply(ready, &record).unwrap();
    }
    let before = memory.usage().used;
    let record = record("tenant-extra", 1, None, MAXIMUM_TENANTS as u64 + 1);
    assert!(
        matches!(catalog.prepare(&record),Err(Error::Backpressure {code,..}) if code=="OBJECT_POLICY_TENANT_LIMIT")
    );
    assert_eq!(memory.usage().used, before);
    assert!(catalog.watermark("tenant-extra").unwrap().is_none());
    drop(catalog);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn prepared_root_install_requires_no_new_parent_capacity_after_admission() {
    let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
    let mut catalog = PolicyCatalog::with_parent(&memory);
    let record = record("tenant-a", 1, None, 1);
    let prepared = catalog.prepare(&record).unwrap();
    let held = memory
        .reserve(memory.usage().limit - memory.usage().used)
        .unwrap();
    catalog.apply(prepared, &record).unwrap();
    assert_eq!(
        catalog.watermark("tenant-a").unwrap().unwrap().generation,
        1
    );
    drop(held);
    drop(catalog);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn current_lease_keeps_its_parent_allocation_until_drop() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let admin = principal("tenant-a", "admin-a", true);
    db.publish_object_policy(&admin, "first", &request("tenant-a", 1, None, "admin-a"))
        .unwrap();
    drop(db.current_object_policy(&admin, 30_000).unwrap());
    let parent = db.resource_governor.retained_memory();
    let before = parent.usage().used;
    let lease = db.current_object_policy(&admin, 30_000).unwrap();
    assert!(parent.usage().used >= before + 6 * 1024 * 1024);
    assert_eq!(lease.generation(), 1);
    drop(lease);
    assert_eq!(parent.usage().used, before);
}

#[test]
fn simultaneous_cas_publications_commit_exactly_one_without_hidden_retry() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(test_config::bounded_database_fixture(root.path())).unwrap());
    db.publish_object_policy(
        &principal("tenant-a", "admin-a", true),
        "first",
        &request("tenant-a", 1, None, "admin-a"),
    )
    .unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let threads: Vec<_> = (2..=3)
        .map(|generation| {
            let db = db.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                db.publish_object_policy(
                    &principal("tenant-a", "admin-a", false),
                    &format!("concurrent-{generation}"),
                    &request("tenant-a", generation, Some(1), "admin-a"),
                )
            })
        })
        .collect();
    let results: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    for error in results.into_iter().filter_map(Result::err) {
        assert!(matches!(
            error,
            Error::Conflict(_) | Error::Backpressure { .. }
        ));
    }
    assert_eq!(db.state.read().unwrap().commit_seq, 2);
    assert_eq!(db.verify().unwrap().commit_seq, 2);
}

#[test]
fn absolute_deadline_expiry_after_storage_prepare_does_not_start_wal() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(test_config::bounded_database_fixture(root.path())).unwrap());
    let before = db.resource_governor.retained_memory().usage().used;
    let (entered, release) = db.arm_integration_storage_prepared_pause();
    let writer_db = db.clone();
    let writer = std::thread::spawn(move || {
        let mut req = request("tenant-a", 1, None, "admin-a");
        req.deadline_ms = 250;
        writer_db.publish_object_policy(&principal("tenant-a", "admin-a", true), "deadline", &req)
    });
    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    release.send(()).unwrap();
    assert!(matches!(
        writer.join().unwrap(),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(db.state.read().unwrap().commit_seq, 0);
    assert!(db.is_ready());
    assert_eq!(db.resource_governor.retained_memory().usage().used, before);
}

#[test]
fn raw_record_size_and_fingerprint_are_checked_before_json_decode() {
    let record = record("tenant-a", 1, None, 1);
    let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
    let (mark, _ownership) = validation::validate_record(&record, &memory).unwrap();
    let bytes = serde_json::to_vec(&record).unwrap();
    assert_eq!(mark.record_bytes, bytes.len());
    source::decode_bound_record(&bytes, mark).unwrap();
    let mut changed = bytes.clone();
    changed[0] = b'[';
    assert!(
        matches!(source::decode_bound_record(&changed,mark),Err(Error::Corruption {reason,..}) if reason.contains("fingerprint"))
    );
    changed = bytes;
    changed.push(b' ');
    assert!(
        matches!(source::decode_bound_record(&changed,mark),Err(Error::Corruption {reason,..}) if reason.contains("fingerprint"))
    );
}

#[test]
fn stale_management_lease_and_busy_state_fail_before_result_publication() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    let admin = principal("tenant-a", "admin-a", true);
    db.publish_object_policy(&admin, "first", &request("tenant-a", 1, None, "admin-a"))
        .unwrap();
    let lease = db
        .load_current_object_policy("tenant-a", deadline(30_000).unwrap())
        .unwrap()
        .unwrap();
    db.publish_object_policy(&admin, "next", &request("tenant-a", 2, Some(1), "admin-b"))
        .unwrap();
    assert!(
        matches!(lease.verify_current(&db),Err(Error::CodedConflict {code,..}) if code=="OBJECT_POLICY_GENERATION_CHANGED")
    );
    let held = db.state.write().unwrap();
    assert!(
        matches!(db.current_object_policy(&principal("tenant-a","admin-b",false),30_000),Err(Error::Backpressure {code,..}) if code=="OBJECT_POLICY_READ_BUSY")
    );
    drop(held);
}

#[test]
fn same_policy_in_another_database_cannot_reuse_an_admission_lease() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let first = Database::open(test_config::bounded_database_fixture(a.path())).unwrap();
    let second = Database::open(test_config::bounded_database_fixture(b.path())).unwrap();
    let admin = principal("tenant-a", "admin-a", true);
    let req = request("tenant-a", 1, None, "admin-a");
    first.publish_object_policy(&admin, "first", &req).unwrap();
    second.publish_object_policy(&admin, "first", &req).unwrap();
    let lease = first.current_object_policy(&admin, 30_000).unwrap();
    assert!(
        matches!(lease.verify_current(&second),Err(Error::CodedConflict {code,..}) if code=="OBJECT_POLICY_DATABASE_MISMATCH")
    );
    lease.verify_current(&first).unwrap();
}
