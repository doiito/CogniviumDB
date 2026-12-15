//! Real captured WAL Control/current survive later commits and namespace updates.
use super::storage_pressure::RetainedFixture;
use super::*;
use crate::engine::test_tempdir as tempfile;

#[test]
fn original_wal_inputs_publish_and_reopen_captured_head_after_source_advances() {
    let f = RetainedFixture::new(reencryption_runtime_fixture());
    let captured = f
        .runtime
        .capture_wal_backup_sources_for_test(Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let head = captured.head();
    for key in ["wal-input-advance-one", "wal-input-advance-two"] {
        f.runtime
            .ingest("tenant-live-set", key, crate::engine::tests::input())
            .unwrap();
    }
    assert_eq!(f.runtime.heads().unwrap(), (head + 2, head + 2, head + 2));
    let parent = super::super::captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let output = parent.path().join("backup");
    let mut plan = BackupPlan::new(BackupLimits::default())
        .unwrap()
        .with_source_owner_memory(&f.catalog_memory)
        .unwrap();
    for name in ["FORMAT", "DATABASE_ID"] {
        crate::engine::backup::add_source(
            &mut plan,
            name.into(),
            f.directory.path().join(name),
            None,
            &f.device_io,
        )
        .unwrap();
    }
    captured.authenticate_into_plan(&mut plan).unwrap();
    assert!(
        plan.sources()
            .iter()
            .any(|(name, source)| name.starts_with("wal/WAL-")
                && std::fs::metadata(&source.source).unwrap().len() > source.bytes),
        "current must have grown beyond its captured prefix"
    );
    let resources = bridge_resources(
        f.device_io.clone(),
        f.provider.clone(),
        BRIDGE_NEW_KEY_ID,
        &[BRIDGE_OLD_KEY_ID],
    );
    let original = resources.wal_resources();
    let manifest = cognivium_backup_local::publish_with_io(
        plan,
        &output,
        head,
        1,
        &BackupIo::shared(f.device_io.clone(), IoContext::bulk()),
        |path| {
            let target = EncryptedWalReadOnly::open_existing_with_resources(path, original)?;
            if target.head() != head {
                return Err(StableError::new(
                    "CAPTURED_WAL_HEAD",
                    "copied Control/current no longer represent captured H",
                ));
            }
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(manifest.commit_seq, head);
    assert_eq!(
        EncryptedWalReadOnly::open_existing_with_resources(&output, resources.wal_resources())
            .unwrap()
            .head(),
        head
    );
}
