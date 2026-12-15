use super::*;

#[path = "history/boundaries.rs"]
mod boundaries;
#[cfg(feature = "fault-injection")]
#[path = "history/faults.rs"]
mod faults;
#[path = "history/recovery.rs"]
mod recovery;

#[cfg(feature = "fault-injection")]
fn custom_fixture(
    provider: Arc<dyn cognivium_envelope_crypto::KeyProvider>,
    adjust: impl FnOnce(&mut DatabaseConfig),
) -> Fixture {
    let root = crate::engine::test_tempdir::tempdir().unwrap();
    let mut config = config(&root.path().join("db"));
    adjust(&mut config);
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap();
    let db = Arc::new(EncryptedDatabase::open(config, runtime).unwrap());
    seed(&db);
    bind(&db);
    let path = root.path().join("source");
    fs::create_dir(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    let source = db
        .initialize_object_security_anchor_source(
            &db.trusted_host_security_anchor_bootstrap(),
            &path,
            &authority(),
            Duration::from_secs(30),
            &mut work(),
        )
        .unwrap();
    let f = Fixture {
        root,
        db,
        source,
        path,
    };
    bootstrap(&f).unwrap();
    f
}

fn populate(f: &Fixture, gap: u64) {
    for generation in 2..=gap + 1 {
        publish(&f.db, generation);
    }
    f.source.refresh_tenant("tenant-a", &mut work()).unwrap();
}
fn prepare(f: &Fixture) -> EncryptedPreparedObjectSecurityHistory {
    prepare_with(&f.db, f.source.clone(), work()).unwrap()
}
fn prepare_with(
    db: &EncryptedDatabase,
    provider: Arc<dyn PolicyFloorProvider>,
    work: ResourceBudget,
) -> Result<EncryptedPreparedObjectSecurityHistory> {
    db.prepare_object_security_history(
        &db.trusted_host_security_history_maintenance(),
        &admin(),
        &authority(),
        provider,
        work,
    )
}
fn scratch_files(root: &Path) -> Vec<PathBuf> {
    let mut pending = vec![root.join("projection-scratch")];
    let mut files = Vec::new();
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                pending.push(entry.path());
            } else {
                files.push(entry.path());
            }
        }
    }
    files
}
fn cipher_runs(db: &EncryptedDatabase) -> Vec<PathBuf> {
    scratch_files(&db.config.data_dir)
        .into_iter()
        .filter(|path| fs::read(path).unwrap().starts_with(b"CGVIMM01"))
        .collect()
}
fn finish(f: &Fixture, job: &mut EncryptedPreparedObjectSecurityHistory) -> Vec<usize> {
    let mut lengths = Vec::new();
    while let Some(chunk) = job.next_chunk(&f.db).unwrap() {
        lengths.push(chunk.proof(&f.db).unwrap().steps().len());
        job.publish_chunk(&f.db, &f.source, chunk).unwrap();
    }
    assert!(job.is_complete());
    check(f).unwrap();
    lengths
}

#[test]
fn encrypted_history_513_uses_ciphertext_physical_admission_and_three_original_chunks() {
    let f = fixture(true);
    populate(&f, 513);
    assert!(matches!(f.db.prepare_object_security_succession(
        &admin(), &authority(), f.source.clone(), &mut work(), 30_000,
    ), Err(Error::CodedConflict { code, .. }) if code == "OBJECT_SECURITY_HISTORY_MAINTENANCE_REQUIRED"));
    let before = f.db.resources.projection_memory.usage().used;
    let mut original = work();
    original.consume_candidates(7).unwrap();
    original.consume_io(4096).unwrap();
    let candidates = original.remaining_candidates();
    let bytes = original.remaining_io_bytes();
    let mut job = prepare_with(&f.db, f.source.clone(), original).unwrap();
    assert_eq!((job.stats().successors, job.stats().chunks), (513, 3));
    assert!(job.stats().encrypted_scratch);
    assert!(job.stats().scratch_physical_upper_bytes > job.stats().sort_plan.maximum_scratch_bytes);
    assert!(bytes - job.remaining_io_bytes() >= job.stats().scratch_io_precharged_bytes);
    assert!(job.remaining_candidates() < candidates);
    let runs = cipher_runs(&f.db);
    assert!(!runs.is_empty());
    let policy_digest =
        f.db.current_object_policy(&admin(), 30_000)
            .unwrap()
            .digest();
    for path in runs {
        let bytes = fs::read(path).unwrap();
        assert!(
            !bytes
                .windows(policy_digest.len())
                .any(|bytes| bytes == policy_digest)
        );
    }
    assert_eq!(finish(&f, &mut job), [256, 256, 1]);
    assert!(scratch_files(&f.db.config.data_dir).is_empty());
    drop(job);
    assert_eq!(f.db.resources.projection_memory.usage().used, before);
}

#[test]
fn encrypted_history_zero_gap_and_business_advance_preserve_native_security_target() {
    let f = fixture(true);
    let mut job = prepare(&f);
    assert_eq!((job.stats().successors, job.stats().chunks), (0, 1));
    f.db.ingest(
        "tenant-b",
        "business-only-history",
        crate::engine::tests::input(),
    )
    .unwrap();
    assert_eq!(finish(&f, &mut job), [0]);
    let chunk = prepare(&f).next_chunk(&f.db).unwrap().unwrap();
    // Dropping the originating recipe immediately fences even a zero-step chunk.
    assert!(chunk.proof(&f.db).is_err());
}

#[test]
fn encrypted_history_pending_unpublished_ack_and_cross_recipe_are_fenced() {
    let f = fixture(true);
    populate(&f, 2);
    let head = fs::read(head_path(&f)).unwrap();
    let mut pending = prepare(&f);
    let chunk = pending.next_chunk(&f.db).unwrap().unwrap();
    assert!(pending.next_chunk(&f.db).is_err());
    assert!(chunk.proof(&f.db).is_err());
    let mut unpublished = prepare(&f);
    let chunk = unpublished.next_chunk(&f.db).unwrap().unwrap();
    assert!(unpublished.acknowledge_published(&f.db, chunk).is_err());
    assert!(unpublished.next_chunk(&f.db).is_err());
    let mut a = prepare(&f);
    let chunk_a = a.next_chunk(&f.db).unwrap().unwrap();
    // The original scratch root permits one live workspace. Like the shared
    // plaintext test, release only its cursor to reach the identity fence.
    a.release_cursor_for_test();
    let mut b = prepare(&f);
    let chunk_b = b.next_chunk(&f.db).unwrap().unwrap();
    chunk_a.proof(&f.db).unwrap();
    chunk_b.proof(&f.db).unwrap();
    assert!(b.publish_chunk(&f.db, &f.source, chunk_a).is_err());
    assert!(chunk_b.proof(&f.db).is_err());
    assert!(a.next_chunk(&f.db).is_err());
    assert_eq!(fs::read(head_path(&f)).unwrap(), head);
    assert!(!a.is_complete() && !b.is_complete());
}

#[test]
fn encrypted_history_security_advance_and_postpublication_race_require_fresh_recipe() {
    let f = fixture(true);
    populate(&f, 1);
    let mut old = prepare(&f);
    let chunk = old.next_chunk(&f.db).unwrap().unwrap();
    publish(&f.db, 3);
    assert!(chunk.proof(&f.db).is_err());
    assert!(old.publish_chunk(&f.db, &f.source, chunk).is_err());
    let mut job = prepare(&f);
    let chunk = job.next_chunk(&f.db).unwrap().unwrap();
    super::super::super::security_anchor::set_publish_hook(Box::new(|db| publish(db, 4)));
    assert!(matches!(job.publish_chunk(&f.db, &f.source, chunk),
        Err(Error::CodedConflict { code, .. }) if code == "OBJECT_SECURITY_ANCHOR_STAGED"));
    assert!(!job.is_complete());
    assert!(job.next_chunk(&f.db).is_err());
    let mut retry = prepare(&f);
    assert_eq!(retry.stats().successors, 1);
    assert_eq!(finish(&f, &mut retry), [1]);
}

#[test]
fn encrypted_history_provider_callbacks_run_without_host_locks_and_recheck_native_head() {
    struct Callback {
        source: Arc<DirectorySecurityAnchors>,
        action: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }
    impl std::fmt::Debug for Callback {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Callback([REDACTED])")
        }
    }
    impl PolicyFloorProvider for Callback {
        fn current_floor(
            &self,
            tenant: &str,
            deadline: Instant,
        ) -> std::result::Result<PolicyFloor, FloorError> {
            let action = self.action.lock().unwrap().take();
            if let Some(action) = action {
                action();
            }
            self.source.current_floor(tenant, deadline)
        }
    }
    let f = fixture(true);
    populate(&f, 2);
    let db = f.db.clone();
    let provider = Arc::new(Callback {
        source: f.source.clone(),
        action: std::sync::Mutex::new(Some(Box::new(move || {
            db.ingest(
                "tenant-b",
                "source-callback-no-lock",
                crate::engine::tests::input(),
            )
            .unwrap();
        }))),
    });
    let mut job = prepare_with(&f.db, provider.clone(), work()).unwrap();
    let db = f.db.clone();
    *provider.action.lock().unwrap() = Some(Box::new(move || publish(&db, 4)));
    assert!(job.next_chunk(&f.db).is_err());
    assert!(job.next_chunk(&f.db).is_err());
    assert_eq!(
        f.source
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .unwrap()
            .policy_generation,
        1
    );
    assert_eq!(finish(&f, &mut prepare(&f)), [3]);
}
