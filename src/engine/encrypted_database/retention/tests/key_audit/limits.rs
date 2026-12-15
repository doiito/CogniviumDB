use super::*;
use std::os::unix::fs::PermissionsExt;
use std::time::Duration;

#[test]
fn original_metadata_pressure_work_caps_and_corrupt_manifest_refuse_without_mutation() {
    let _physical = physical();
    for case in 0..4 {
        let f = prepared(None);
        let mut config = f.config.clone();
        let runtime = f.runtime.clone();
        if case == 1 {
            config.retention_runtime.open_io_budget_bytes = 1;
        }
        if case == 2 {
            config.retention_runtime.open_timeout_millis = 1;
        }
        drop(f.db);
        let db = EncryptedDatabase::open(config.clone(), runtime).unwrap();
        let head = db.commit_seq().unwrap();
        let parent = db.runtime.test_retention_catalog_memory().unwrap();
        let baseline = parent.usage().used;
        let held = (case == 0).then(|| parent.reserve(parent.available_bytes()).unwrap());
        let held_bytes = held.as_ref().map_or(0, |r| r.bytes());
        let outputs = f.provider.outputs.load(Ordering::SeqCst);
        let wal = f.provider.wal.load(Ordering::SeqCst);
        let mut changed = None;
        if case == 3 {
            let manifest = tree(&config.data_dir)
                .keys()
                .find(|path| {
                    path.starts_with("index-artifacts/generations")
                        && path
                            .file_name()
                            .unwrap()
                            .to_string_lossy()
                            .to_ascii_lowercase()
                            .contains("manifest")
                })
                .unwrap()
                .clone();
            let path = config.data_dir.join(manifest);
            let original = std::fs::read(&path).unwrap();
            let permissions = std::fs::metadata(&path).unwrap().permissions();
            std::fs::set_permissions(
                &path,
                std::fs::Permissions::from_mode(permissions.mode() | 0o200),
            )
            .unwrap();
            let mut corrupt = original.clone();
            corrupt[0] ^= 1;
            std::fs::write(&path, corrupt).unwrap();
            std::fs::set_permissions(&path, permissions.clone()).unwrap();
            changed = Some((path, original, permissions));
        }
        let files = tree(&config.data_dir);
        let failure = if case == 2 {
            db.runtime
                .test_at_key_audit_scan(
                    |_| std::thread::sleep(Duration::from_millis(2)),
                    || db.key_dependency_snapshot(),
                )
                .unwrap_err()
        } else {
            db.key_dependency_snapshot().unwrap_err()
        };
        let expected = match case {
            0 | 1 => matches!(failure, Error::Backpressure { .. }),
            2 => matches!(failure, Error::DeadlineExceeded),
            _ => matches!(failure, Error::Corruption { .. }),
        };
        assert!(
            expected,
            "case {case} rejected its actual fault: {failure:?}"
        );
        assert_eq!(db.commit_seq().unwrap(), head);
        db.ready().unwrap();
        assert_eq!(tree(&config.data_dir), files);
        assert_eq!(parent.usage().used, baseline + held_bytes);
        assert_eq!(f.provider.outputs.load(Ordering::SeqCst), outputs);
        assert_eq!(f.provider.wal.load(Ordering::SeqCst), wal);
        drop(held);
        assert_eq!(parent.usage().used, baseline);
        if let Some((path, original, permissions)) = changed {
            std::fs::set_permissions(
                &path,
                std::fs::Permissions::from_mode(permissions.mode() | 0o200),
            )
            .unwrap();
            std::fs::write(&path, original).unwrap();
            std::fs::set_permissions(path, permissions).unwrap();
        }
    }
}
