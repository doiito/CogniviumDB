use std::fs::{File, TryLockError};

use cognivium_index_api::ArtifactQuarantineSweep;

use super::{
    SweepOwner,
    tests::{fixture, work},
};

#[test]
fn shared_reader_cannot_enter_a_partially_deleted_background_tree() {
    let (_root, store, parent) = fixture(2);
    let mut owner = SweepOwner::begin_background(&store, 100, 1, &mut work(1)).unwrap();
    for _ in 0..1000 {
        owner.advance(&mut work(1)).unwrap();
        if owner
            .active
            .as_ref()
            .is_some_and(|active| active.cleanup.progress().removed_members != 0)
        {
            let path = owner.active.as_ref().unwrap().path.clone();
            let file = File::open(&path).unwrap();
            assert!(
                matches!(file.try_lock_shared(), Err(TryLockError::WouldBlock)),
                "an already modified tree must not admit a new reader between windows"
            );
            drop(file);
            let mut completed = false;
            for _ in 0..1000 {
                let progress = owner.advance(&mut work(1)).unwrap();
                if progress.complete {
                    assert_eq!(
                        (progress.report.purged, progress.report.purged_bytes),
                        (2, 10)
                    );
                    completed = true;
                    break;
                }
            }
            assert!(completed);
            drop(owner);
            assert_eq!(parent.usage().used, 0);
            return;
        }
    }
    panic!("did not observe a partial deletion window");
}
