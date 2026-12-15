//! Exact physical quarantine quota and one-byte-short deferral.
use super::*;

#[test]
fn physical_quarantine_byte_quota_exact_and_one_short_preserve_unselected_ciphertexts() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for exact in [false, true] {
        let root = Root::new();
        let fixture = LocalStorageConfig {
            quarantine_grace_seconds: 3600,
            max_purge_bytes: 1,
            ..Default::default()
        };
        let resources = StorageResources::isolated(&fixture).unwrap();
        let memory = resources.metadata_memory().clone();
        let provider = Arc::new(PausedProvider::new());
        let records = fixture::seed(root.path(), &fixture, &resources, &provider, 3);
        let smallest = records
            .iter()
            .map(|r| r.physical.physical_bytes)
            .min()
            .unwrap();
        assert!(smallest > 1);
        let config = LocalStorageConfig {
            max_quarantine_bytes: if exact { smallest } else { smallest - 1 },
            ..fixture
        };
        let storage = fixture::open(root.path(), &config, &resources, &provider);
        let before = namespace(root.path());
        let calls = provider.calls.load(Ordering::SeqCst);
        let report = storage.reclaim_storage().unwrap();
        assert_eq!((report.purged_files, report.retired_pending), (0, 3));
        if exact {
            assert_eq!(
                (report.quarantined_files, report.quarantined_bytes),
                (1, smallest)
            );
            assert_eq!(provider.calls.load(Ordering::SeqCst) - calls, 4);
            assert_eq!(
                storage.read_state().unwrap().file_view.manifest.generation,
                5
            );
            let selected = records
                .iter()
                .find(|r| r.physical.physical_bytes == smallest)
                .unwrap();
            assert!(quarantine(root.path(), selected).is_file());
            for record in &records {
                let path = if record.name == selected.name {
                    quarantine(root.path(), record)
                } else {
                    root.path().join("base").join(&record.name)
                };
                let bytes = fs::read(path).unwrap();
                assert_eq!(bytes.len() as u64, record.physical.physical_bytes);
                assert_eq!(
                    blake3::hash(&bytes).as_bytes(),
                    &record.physical.physical_digest
                );
            }
        } else {
            assert_eq!((report.quarantined_files, report.quarantined_bytes), (0, 0));
            assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
            assert_eq!(namespace(root.path()), before);
            assert_eq!(
                storage.read_state().unwrap().file_view.manifest.generation,
                3
            );
        }
        assert!(storage.is_write_healthy());
        let names = namespace(root.path());
        drop(storage);
        assert_eq!(memory.usage().used, 0);
        let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
            root.path(),
            config,
            resources,
            provider.as_ref(),
            trusted_root(),
        )
        .unwrap();
        assert_eq!(readonly.maintenance_snapshot().unwrap().retired_pending, 3);
        assert_eq!(namespace(root.path()), names);
        drop(readonly);
        assert_eq!(memory.usage().used, 0);
        eprintln!(
            "quarantine-batch-bytes exact={exact} quota={} physical={smallest} namespace_bound=true",
            if exact { smallest } else { smallest - 1 }
        );
    }
}
