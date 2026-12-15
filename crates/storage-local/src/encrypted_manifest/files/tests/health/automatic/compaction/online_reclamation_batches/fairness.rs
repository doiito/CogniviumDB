//! New restored debt cannot starve older eligible physical objects.
use super::*;

#[test]
fn old_eligible_debt_precedes_new_arrivals_without_resetting_quarantined_grace() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        max_quarantine_files: 1,
        quarantine_grace_seconds: 3600,
        ..Default::default()
    };
    let resources = StorageResources::isolated(&config).unwrap();
    let memory = resources.metadata_memory().clone();
    let provider = Arc::new(PausedProvider::new());
    let old = fixture::seed(root.path(), &config, &resources, &provider, 3);
    let storage = fixture::open(root.path(), &config, &resources, &provider);
    assert_eq!(storage.reclaim_storage().unwrap().quarantined_files, 1);
    assert!(quarantine(root.path(), &old[0]).is_file());
    let first = starts(&storage);
    drop(storage);
    assert_eq!(memory.usage().used, 0);
    let new = fixture::append(root.path(), &config, &resources, &provider, 2);
    assert!(
        new.iter()
            .all(|r| r.retired_generation > old[0].retired_generation)
    );
    let storage = fixture::open(root.path(), &config, &resources, &provider);
    assert_eq!(storage.maintenance_snapshot().unwrap().retired_pending, 5);
    assert_eq!(starts(&storage), first);
    let mut previous = first;
    for (index, record) in [&old[1], &old[2], &new[0], &new[1]].into_iter().enumerate() {
        let report = storage.reclaim_storage().unwrap();
        assert_eq!(
            (
                report.quarantined_files,
                report.purged_files,
                report.retired_pending
            ),
            (1, 0, 5)
        );
        assert!(quarantine(root.path(), record).is_file());
        let current = starts(&storage);
        assert_eq!(current.len(), index + 2);
        for (name, start) in previous {
            assert_eq!(current[&name], start);
        }
        previous = current;
        assert_eq!(
            catalog(&storage)
                .iter()
                .filter(|r| r.phase == RetirementPhase::Published)
                .count(),
            3 - index
        );
    }
    assert!(storage.is_write_healthy());
    drop(storage);
    assert_eq!(memory.usage().used, 0);
    eprintln!("quarantine-batch-fairness old=3 new=2 cap=1 older_first=true grace_preserved=true");
}
