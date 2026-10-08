use std::fs::{self, File, FileTimes};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cognivium_common::{Deadline, SharedMemoryBudget, StableError};
use cognivium_index_api::ArtifactStore;
use cognivium_resource_governor::{DeviceIoGovernor, DeviceIoOperationLimits, IoContext};

use crate::quarantine::transition_millis;
use crate::tests::{artifact_key, files, seed};
use crate::{LocalArtifactStore, system_time_millis};

#[test]
fn a_just_quarantined_old_generation_is_not_purged_before_its_grace() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    store.publish(seed(1), files()).unwrap();
    let old_time = UNIX_EPOCH + Duration::from_secs(1_000_000);
    File::open(store.generation_path(&artifact_key(1)).unwrap())
        .unwrap()
        .set_times(FileTimes::new().set_modified(old_time))
        .unwrap();
    let cutoff = system_time_millis(SystemTime::now()).unwrap() - 3_600_000;
    store.quarantine(&artifact_key(1), "retired").unwrap();
    assert!(!store.contains(&artifact_key(1)).unwrap());
    let report = store.sweep_quarantine(cutoff, 1).unwrap();
    assert_eq!(report.scanned, 1);
    assert_eq!(
        report.purged, 0,
        "grace starts at quarantine, not original creation"
    );
    assert_eq!(
        fs::read_dir(root.path().join("quarantine"))
            .unwrap()
            .count(),
        1
    );
    assert_eq!(store.load_memory_snapshot().memory.used, 0);
}

fn named(generation: u64, millis: u64) -> String {
    format!(
        "q-{}-g-{generation:020}-{}-t-{millis:020}",
        "a".repeat(64),
        "b".repeat(16)
    )
}

#[test]
fn stable_transition_time_not_member_mtime_controls_selection_and_ties() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let age = 1_000_000u64;
    for id in [2, 1] {
        let path = root.path().join("quarantine").join(named(id, age));
        fs::create_dir(&path).unwrap();
        fs::write(path.join("data"), b"purge").unwrap();
        File::open(&path)
            .unwrap()
            .set_times(FileTimes::new().set_modified(SystemTime::now() + Duration::from_secs(3600)))
            .unwrap();
    }
    assert_eq!(store.sweep_quarantine(age - 1, 1).unwrap().purged, 0);
    let report = store.sweep_quarantine(age, 1).unwrap();
    assert_eq!(
        (report.scanned, report.purged, report.purged_bytes),
        (2, 1, 5)
    );
    assert!(!root.path().join("quarantine").join(named(1, age)).exists());
    assert!(root.path().join("quarantine").join(named(2, age)).is_dir());
    assert_eq!(store.sweep_quarantine(age, 1).unwrap().purged, 1);
}

#[test]
fn transition_age_parser_rejects_noncanonical_and_unknown_names() {
    assert_eq!(transition_millis(named(1, 42).as_ref()), Some(42));
    let id = uuid::Uuid::now_v7();
    let (secs, nanos) = id.get_timestamp().unwrap().to_unix();
    assert_eq!(
        transition_millis(format!("uncertain-{id}").as_ref()),
        Some(secs * 1000 + u64::from(nanos) / 1_000_000)
    );
    for name in [
        named(0, 42),
        named(1, 42).to_uppercase(),
        named(1, 42).replace("-t-", "-t-+"),
        named(1, 42).replace("00000000000000000042", "42"),
        format!("{}-extra", named(1, 42)),
        named(1, 42).replace("00000000000000000042", "99999999999999999999"),
        named(1, 42).split("-t-").next().unwrap().to_owned(),
        format!("uncertain-{id}").to_uppercase(),
        "uncertain-00000000-0001-7000-0000-000000000000".into(),
        format!("uncertain-{}", uuid::Uuid::nil()),
        "foreign".into(),
    ] {
        assert_eq!(transition_millis(name.as_ref()), None, "{name}");
    }
}

#[test]
fn unknown_legacy_and_future_age_are_preserved_without_mtime_guessing() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let legacy = named(1, 42).split("-t-").next().unwrap().to_owned();
    for name in [legacy, "foreign".into(), named(1, u64::MAX)] {
        let path = root.path().join("quarantine").join(name);
        fs::create_dir(&path).unwrap();
        fs::write(path.join("data"), b"preserve").unwrap();
        File::open(&path)
            .unwrap()
            .set_times(FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(1_000_000)))
            .unwrap();
    }
    let report = store
        .sweep_quarantine(system_time_millis(SystemTime::now()).unwrap(), 4096)
        .unwrap();
    assert_eq!((report.scanned, report.purged), (3, 0));
    assert_eq!(
        fs::read_dir(root.path().join("quarantine"))
            .unwrap()
            .count(),
        3
    );
}

#[cfg(unix)]
#[test]
fn non_utf8_unknown_names_do_not_authorize_deletion() {
    use std::os::unix::ffi::OsStringExt;
    let name = std::ffi::OsString::from_vec(vec![0xff]);
    assert_eq!(transition_millis(&name), None);
    let root = tempfile::tempdir().unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let path = root.path().join("quarantine").join(name);
    fs::create_dir(&path).unwrap();
    let report = store
        .sweep_quarantine(system_time_millis(SystemTime::now()).unwrap(), 1)
        .unwrap();
    assert_eq!((report.scanned, report.purged), (1, 0));
    assert!(path.is_dir());
}

#[test]
fn target_creation_is_governed_and_no_replace_is_atomic() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let target = root.path().join("target");
    for path in [&source, &target] {
        fs::create_dir(path).unwrap();
    }
    fs::write(source.join("data"), b"source").unwrap();
    fs::write(target.join("data"), b"target").unwrap();
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let scope = governor
        .observe_scoped_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    assert_eq!(
        scope
            .run(|| crate::io::rename_no_replace_with_target(
                &source,
                &governor,
                IoContext::maintenance(),
                || Ok(target.clone())
            ))
            .unwrap(),
        None
    );
    assert_eq!(fs::read(source.join("data")).unwrap(), b"source");
    assert_eq!(fs::read(target.join("data")).unwrap(), b"target");
    assert_eq!(
        scope
            .run(|| crate::io::rename_no_replace_with_target(
                &source,
                &governor,
                IoContext::maintenance(),
                || panic!("must not construct target before admission")
            ))
            .unwrap_err()
            .code,
        "IO_OPERATION_LIMIT"
    );
    assert_eq!(scope.seal().unwrap().metadata_operations, 1);
    drop(scope);
    assert_eq!(memory.usage().used, 0);
    let error = crate::io::rename_no_replace_with_target(
        &source,
        &governor,
        IoContext::maintenance(),
        || Err(StableError::new("ARTIFACT_TIME", "time unavailable")),
    )
    .unwrap_err();
    assert_eq!(error.code, "ARTIFACT_TIME");
    assert!(source.is_dir());
}

#[test]
fn uncertain_transition_name_survives_directory_mtime_changes() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    store.publish(seed(1), files()).unwrap();
    let original = store.generation_path(&artifact_key(1)).unwrap();
    store.quarantine_uncertain_publish(&original, IoContext::maintenance());
    assert!(!original.exists());
    let entry = fs::read_dir(root.path().join("quarantine"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let age = transition_millis(&entry.file_name()).unwrap();
    File::open(entry.path())
        .unwrap()
        .set_times(FileTimes::new().set_modified(UNIX_EPOCH))
        .unwrap();
    assert_eq!(store.sweep_quarantine(age - 1, 1).unwrap().purged, 0);
    let now = system_time_millis(SystemTime::now()).unwrap();
    assert!(age <= now);
    assert_eq!(store.sweep_quarantine(now, 1).unwrap().purged, 1);
}
