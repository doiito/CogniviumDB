//! Unwinding either side disconnects its peers before the scoped join begins.
use super::*;
use crate::{FaultAction, FaultPoint};
use std::sync::mpsc;

pub(super) struct CaseDirectory(Option<tempfile::TempDir>);

impl CaseDirectory {
    pub(super) fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }

    pub(super) fn path(&self) -> &std::path::Path {
        self.0.as_ref().unwrap().path()
    }
}

impl Drop for CaseDirectory {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(root) = self.0.take()
        {
            eprintln!(
                "retained_read_view_publication_failure_root={}",
                root.keep().display()
            );
        }
    }
}

pub(super) fn exercise(storage: Arc<LocalStorage>) {
    std::thread::scope(|scope| {
        // These owners must be inside the scope closure: on writer unwind
        // their destruction wakes readers before scope waits for their joins.
        let mut starts = Vec::with_capacity(3);
        let mut acknowledgements = Vec::with_capacity(3);
        for _ in 0..3 {
            let (start_send, start_receive) = mpsc::channel();
            let (done_send, done_receive) = mpsc::channel();
            starts.push(start_send);
            acknowledgements.push(done_receive);
            let storage = storage.clone();
            scope.spawn(move || {
                let pinned = storage.snapshot(CommitSeq(1)).unwrap();
                let id = ResourceId::parse("a").unwrap();
                if done_send.send(()).is_err() {
                    return;
                }
                for _ in 2..=17 {
                    if start_receive.recv().is_err() {
                        return;
                    }
                    for _ in 0..12 {
                        let head = storage.head().unwrap();
                        let current = storage.snapshot(head).unwrap().get(&id).unwrap();
                        assert_eq!(
                            current,
                            (!head.0.is_multiple_of(5)).then(|| vec![head.0 as u8; 4097])
                        );
                        assert_eq!(pinned.get(&id).unwrap(), Some(vec![1; 4097]));
                    }
                    if done_send.send(()).is_err() {
                        return;
                    }
                }
            });
        }
        for done in &acknowledgements {
            done.recv()
                .expect("reader failed before initial snapshot capture");
        }
        for seq in 2..=17 {
            for start in &starts {
                start.send(()).expect("reader failed before publication");
            }
            write(&storage, seq, "a", seq % 5 == 0);
            storage.flush_delta().unwrap();
            storage.compact_delta().unwrap();
            if seq % 4 == 0 {
                storage.checkpoint(CommitSeq(seq - 1)).unwrap();
            }
            for done in &acknowledgements {
                done.recv().expect("reader failed during publication");
            }
        }
    });
}

#[test]
fn publication_error_and_unwind_disconnect_readers_before_scope_join_and_keep_old_snapshot() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        let directory = CaseDirectory::new();
        let mut config = config(PayloadCompression::Raw);
        config.compaction_fan_in = 2;
        let storage = Arc::new(LocalStorage::open_with_config(directory.path(), config).unwrap());
        write(&storage, 1, "a", false);
        storage.checkpoint(CommitSeq(1)).unwrap();
        let old = storage.snapshot(CommitSeq(1)).unwrap();
        storage
            .fault_controller()
            .arm(FaultPoint::BeforeReplace, 1, action)
            .unwrap();
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| exercise(storage.clone())));
        // Returning from scope (also on error) proves all three workers joined.
        assert!(result.is_err(), "real publication {action:?} must fail");
        assert!(storage.publication_status().recovery_required);
        assert_eq!(
            old.get(&ResourceId::parse("a").unwrap()).unwrap(),
            Some(vec![1; 4097])
        );
    }
}
