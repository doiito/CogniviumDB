use super::*;
use cognivium_common::Digest;
use std::{fs, path::Path};
mod validation;

pub(super) fn plan(root: &Path) -> BackupPlan {
    let mut plan = BackupPlan::new(BackupLimits::default()).unwrap();
    for (name, data) in [
        ("empty", b"".as_slice()),
        ("nested/deep/payload", b"a backup payload".as_slice()),
    ] {
        let path = root.join(name.replace('/', "-"));
        fs::write(&path, data).unwrap();
        plan.add(
            name.into(),
            BackupSource {
                source: path,
                bytes: data.len() as u64,
                expected_digest: Some(Digest::blake3(data)),
            },
        )
        .unwrap();
    }
    plan
}

#[test]
fn publication_backup_roundtrip_is_exclusive_and_readonly_verifier_detects_corruption() {
    let root = tempfile::tempdir().unwrap();
    let output = root.path().join("backup");
    let manifest = publish(plan(root.path()), &output, 7, 1, |_| Ok(())).unwrap();
    let report = verify(&output, &BackupLimits::default()).unwrap();
    assert_eq!((report.commit_seq, report.files, report.bytes), (7, 2, 16));
    assert_eq!(report.scope, "file-integrity");
    assert_eq!(manifest.files["empty"].blake3, Digest::blake3(b"").value);
    assert_eq!(
        publish(plan(root.path()), &output, 7, 1, |_| Ok(()))
            .unwrap_err()
            .code,
        "BACKUP_EXISTS"
    );
    fs::write(output.join("nested/deep/payload"), b"A backup payload").unwrap();
    let before = fs::read(output.join("nested/deep/payload")).unwrap();
    assert!(verify(&output, &BackupLimits::default()).is_err());
    assert_eq!(
        before,
        fs::read(output.join("nested/deep/payload")).unwrap()
    );
    assert!(!output.join("LOCK").exists());
}

#[test]
fn supplied_manifest_verifies_only_exact_unpublished_staging_bytes() {
    let root = tempfile::tempdir().unwrap();
    let backup = root.path().join("backup");
    let manifest = publish(plan(root.path()), &backup, 7, 1, |_| Ok(())).unwrap();
    let staging = root.path().join("staging");
    fs::create_dir_all(staging.join("nested/deep")).unwrap();
    for name in manifest.files.keys() {
        fs::copy(backup.join(name), staging.join(name)).unwrap();
    }
    let governor = default_governor().unwrap();
    let verify = || {
        verify_files_without_manifest_with_governor(
            &staging,
            &manifest,
            &BackupLimits::default(),
            &governor,
            cognivium_resource_governor::IoContext::maintenance(),
        )
    };
    verify().unwrap();
    let payload = staging.join("nested/deep/payload");
    let original = fs::read(&payload).unwrap();
    fs::write(&payload, b"A backup payload").unwrap();
    assert!(verify().is_err());
    fs::write(&payload, original).unwrap();
    fs::write(staging.join("extra"), b"extra").unwrap();
    assert!(verify().is_err());
    fs::remove_file(staging.join("extra")).unwrap();
    fs::write(staging.join("LOCK"), b"123\n").unwrap();
    assert!(verify().is_err());
    fs::remove_file(staging.join("LOCK")).unwrap();
    fs::copy(backup.join(MANIFEST), staging.join(MANIFEST)).unwrap();
    assert!(verify().is_err());
    fs::remove_file(staging.join(MANIFEST)).unwrap();
    fs::remove_file(staging.join("empty")).unwrap();
    assert!(verify().is_err());
    assert!(!staging.join(MANIFEST).exists());
}

#[test]
fn publication_backup_every_boundary_error_and_unwind_preserves_source_and_partial_output() {
    for (point, occurrence) in FaultPoint::ALL
        .into_iter()
        .map(|p| (p, 1))
        .chain(FaultPoint::REPEATABLE.into_iter().map(|p| (p, 2)))
    {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let root = tempfile::tempdir().unwrap();
            let output = root.path().join("backup");
            let plan = plan(root.path());
            let controller = FaultController::default();
            let governor = cognivium_resource_governor::DeviceIoGovernor::new(
                cognivium_resource_governor::IoGovernorConfig::default(),
            )
            .unwrap();
            let io = BackupIo::shared(
                governor.clone(),
                cognivium_resource_governor::IoContext::bulk(),
            )
            .with_capacity_emergency_reserve_bytes(1)
            .unwrap();
            controller.arm(point, occurrence, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                publish_with_faults_and_io(plan, &output, 7, 1, &io, |_| Ok(()), controller.clone())
            }));
            assert!(result.is_err() || result.unwrap().is_err());
            assert!(controller.was_triggered(), "{point:?}");
            assert_eq!(
                fs::read(root.path().join("nested-deep-payload")).unwrap(),
                b"a backup payload"
            );
            assert!(output.is_dir());
            let published = matches!(
                point,
                FaultPoint::ManifestRenamed | FaultPoint::RootSynced | FaultPoint::ParentSynced
            );
            assert_eq!(
                verify(&output, &BackupLimits::default()).is_ok(),
                published,
                "{point:?}"
            );
            assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
        }
    }
}

#[test]
fn backup_capacity_rejects_before_namespace_mutation_and_retries_on_target_only() {
    use cognivium_resource_governor::{DeviceIoGovernor, IoContext, IoGovernorConfig};

    let root = tempfile::tempdir().unwrap();
    let output = root.path().join("capacity-backup");
    let source_io = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let destination_io = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let io = BackupIo::new(source_io.clone(), destination_io.clone(), IoContext::bulk())
        .with_capacity_emergency_reserve_bytes(1)
        .unwrap();
    let available = u64::MAX;
    let held_bytes = available - 1;
    let held = destination_io
        .reserve_capacity(available, held_bytes, 0)
        .unwrap();
    let rejected_plan = plan(root.path());
    let source_before = fs::read(root.path().join("nested-deep-payload")).unwrap();
    let error = publish_with_io(rejected_plan, &output, 7, 1, &io, |_| Ok(())).unwrap_err();
    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(error.retryable);
    assert!(!output.exists());
    assert_eq!(
        fs::read(root.path().join("nested-deep-payload")).unwrap(),
        source_before
    );
    assert_eq!(source_io.snapshot().unwrap().capacity.observations, 0);
    let rejected = destination_io.snapshot().unwrap().capacity;
    assert_eq!(rejected.reserved_bytes, held_bytes);
    assert_eq!(rejected.rejections, 1);

    drop(held);
    publish_with_io(plan(root.path()), &output, 7, 1, &io, |_| Ok(())).unwrap();
    assert_eq!(verify(&output, &BackupLimits::default()).unwrap().bytes, 16);
    let completed = destination_io.snapshot().unwrap().capacity;
    assert_eq!(completed.reserved_bytes, 0);
    assert_eq!(completed.admissions, 2);
    assert_eq!(completed.rejections, 1);

    let held = destination_io
        .reserve_capacity(u64::MAX, u64::MAX - 1, 0)
        .unwrap();
    let before_conflict = destination_io.snapshot().unwrap().capacity;
    assert_eq!(
        publish_with_io(plan(root.path()), &output, 7, 1, &io, |_| Ok(()))
            .unwrap_err()
            .code,
        "BACKUP_EXISTS"
    );
    assert_eq!(destination_io.snapshot().unwrap().capacity, before_conflict);
    drop(held);
}

#[test]
fn publication_backup_validation_and_source_proof_fail_before_marker() {
    let root = tempfile::tempdir().unwrap();
    let output = root.path().join("invalid");
    assert!(
        publish(plan(root.path()), &output, 0, 0, |_| Err(corrupt(
            "invalid snapshot"
        )))
        .is_err()
    );
    assert!(!output.join(MANIFEST).exists());
    let mut changed = plan(root.path());
    let source = changed.sources.get_mut("nested/deep/payload").unwrap();
    source.expected_digest = Some(Digest::blake3(b"other"));
    let output = root.path().join("bad-digest");
    assert!(publish(changed, &output, 0, 0, |_| Ok(())).is_err());
    assert!(!output.join(MANIFEST).exists());
}

#[test]
fn governed_backup_separates_device_roles_and_preserves_exact_bytes() {
    use cognivium_resource_governor::{DeviceIoGovernor, IoClass, IoContext, IoGovernorConfig};

    let root = super::pinned_input_tests::FailureRoot::new();
    let baseline = root.path().join("baseline");
    let governed = root.path().join("governed");
    let expected = publish(plan(root.path()), &baseline, 7, 1, |_| Ok(())).unwrap();
    let io_config = IoGovernorConfig {
        max_inflight_operations: 1,
        max_inflight_bytes: 16,
        max_request_bytes: 16,
        ..Default::default()
    };
    let source_io = DeviceIoGovernor::new(io_config.clone()).unwrap();
    let destination_io = DeviceIoGovernor::new(io_config).unwrap();
    let io = BackupIo::new(source_io.clone(), destination_io.clone(), IoContext::bulk());
    let actual = publish_with_io(plan(root.path()), &governed, 7, 1, &io, |_| Ok(())).unwrap();
    assert_eq!(actual, expected);
    for relative in [MANIFEST, "empty", "nested/deep/payload"] {
        assert_eq!(
            fs::read(baseline.join(relative)).unwrap(),
            fs::read(governed.join(relative)).unwrap()
        );
    }

    let source = source_io.snapshot().unwrap();
    let destination = destination_io.snapshot().unwrap();
    let source_bulk = &source.classes[&IoClass::Bulk];
    let destination_bulk = &destination.classes[&IoClass::Bulk];
    assert_eq!(source_bulk.completed_bytes_total, 16);
    let manifest_bytes = fs::metadata(governed.join(MANIFEST)).unwrap().len();
    assert_eq!(
        destination_bulk.completed_bytes_total,
        2 * 16 + manifest_bytes
    );
    // Two actual source files: one preflight and one copy-open each. Source
    // path metadata is governed just like original positioned inputs.
    assert_eq!(source_bulk.metadata_admitted_total, 4);
    assert!(destination_bulk.metadata_admitted_total > 0);
    let filesystem = cognivium_resource_governor::filesystem_capacity(root.path()).unwrap();
    let expected_capacity = BackupCapacityPlan::new(
        [0, 16],
        2,
        usize::try_from(manifest_bytes).unwrap(),
        filesystem.allocation_unit_bytes,
    )
    .unwrap();
    assert_eq!(
        destination.capacity.last_required_bytes,
        expected_capacity.requested_bytes
    );
    assert_eq!(
        destination.capacity.last_emergency_reserve_bytes,
        DEFAULT_BACKUP_CAPACITY_EMERGENCY_RESERVE_BYTES
    );

    let verifier_io = DeviceIoGovernor::new(IoGovernorConfig {
        max_inflight_operations: 1,
        max_inflight_bytes: 16,
        max_request_bytes: 16,
        ..Default::default()
    })
    .unwrap();
    verify_with_governor(
        &governed,
        &BackupLimits::default(),
        &verifier_io,
        IoContext::maintenance(),
    )
    .unwrap();
    let verified = verifier_io.snapshot().unwrap();
    assert_eq!(
        verified.classes[&IoClass::Maintenance].completed_bytes_total,
        16 + manifest_bytes
    );
    for snapshot in [&source, &destination, &verified] {
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
    }
}
#[test]
fn backup_reads_actual_legacy_writer_fixture_without_changing_any_file() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../tests/fixtures/legacy-v1.json")).unwrap();
    assert_eq!(
        fixture["source_commit"],
        "3bc7c7e4275966c463da8f0452c25e3284d5ea40"
    );
    let root = tempfile::tempdir().unwrap();
    fs::write(
        root.path().join(MANIFEST),
        fixture["manifest"].as_str().unwrap(),
    )
    .unwrap();
    for (name, bytes) in fixture["files"].as_object().unwrap() {
        let path = root.path().join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes.as_str().unwrap()).unwrap();
    }
    let report = verify(root.path(), &BackupLimits::default()).unwrap();
    assert_eq!((report.commit_seq, report.files, report.bytes), (0, 4, 186));
    assert_eq!(
        fs::read_to_string(root.path().join(MANIFEST)).unwrap(),
        fixture["manifest"]
    );
    for (name, bytes) in fixture["files"].as_object().unwrap() {
        assert_eq!(
            fs::read_to_string(root.path().join(name)).unwrap(),
            bytes.as_str().unwrap()
        );
    }
    assert!(!root.path().join("LOCK").exists());
}
