use std::fs::{self, File, FileTimes};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cognivium_index_api::ArtifactStore;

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
