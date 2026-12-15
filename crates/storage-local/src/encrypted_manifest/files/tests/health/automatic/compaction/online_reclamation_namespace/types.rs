//! Malformed reserved names and non-regular entries never become authority.
use super::*;

#[test]
fn malformed_non_utf8_and_non_regular_namespace_refuse_without_output_or_following_links() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for case in 0..12 {
        let root = Root::new();
        let config = config();
        let resources = StorageResources::isolated(&config).unwrap();
        let provider = Arc::new(PausedProvider::new());
        let storage = seed(root.path(), &config, &resources, &provider);
        let original = storage.capture_encrypted_backup_snapshot().unwrap();
        let record = catalog(&storage).remove(0);
        let source = root.path().join("base").join(&record.name);
        let original_bytes = fs::read(&source).unwrap();
        let kept = root.path().join("kept-original");
        let canary = root.path().join("outside-canary");
        fs::write(&canary, b"outside namespace must remain unchanged").unwrap();
        let unknown = root
            .path()
            .join("base/.retired-00000000000000000999-RUN-00000000000000000998-0000.cvdelta.enc");
        if case < 8 {
            let name = match case {
                0 => format!(".retired-{}-{}", record.retired_generation, record.name).into(),
                1 => format!(".retired-00000000000000000000-{}", record.name).into(),
                2 => format!(".retired-18446744073709551616-{}", record.name).into(),
                3 => format!(".retired-0000000000000000000x-{}", record.name).into(),
                4 => format!(".retired-{:020}-", record.retired_generation).into(),
                5 => unknown.file_name().unwrap().to_owned(),
                6 => format!(
                    ".retired-+{:019}-{}",
                    record.retired_generation, record.name
                )
                .into(),
                7 => OsString::from_vec(b".retired-\xff-unowned".to_vec()),
                _ => unreachable!(),
            };
            fs::write(
                root.path().join("base").join(name),
                b"untrusted reserved entry",
            )
            .unwrap();
        } else {
            let path = if case < 10 {
                fs::rename(&source, &kept).unwrap();
                &source
            } else {
                &unknown
            };
            if case % 2 == 0 {
                symlink(if case < 10 { &kept } else { &canary }, path).unwrap();
            } else {
                fs::create_dir(path).unwrap();
                fs::write(path.join("nested-canary"), b"do not recursively remove").unwrap();
            }
        }
        reject_live(&storage, root.path(), &provider);
        verify_original_backup(original.authenticate().unwrap());
        drop(storage);
        reject_reopen(
            root.path(),
            &config,
            &resources,
            &provider,
            "STORAGE_METRICS_UNTRUSTED",
        );
        if case == 8 || case == 9 {
            assert_eq!(fs::read(&kept).unwrap(), original_bytes);
        }
        assert_eq!(
            fs::read(&canary).unwrap(),
            b"outside namespace must remain unchanged"
        );
        assert_eq!(resources.metadata_memory().usage().used, 0);
        eprintln!(
            "reclaim-namespace-type case={case} live_before_provider=true readonly_writable_refused=true namespace_unchanged=true external_preserved=true original_backup=true refund=true"
        );
    }
}
