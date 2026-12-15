use std::time::Duration;

use cognivium_common::Deadline;
use cognivium_types::CommitSeq;

use crate::LocalStorage;

pub(super) fn assert_rejected(storage: &LocalStorage) {
    let head = CommitSeq(1);
    assert_eq!(
        storage.augment_history(head, []).unwrap_err().code,
        "STORAGE_ENCRYPTED_PROFILE_INCOMPLETE"
    );
    assert_eq!(
        storage
            .reconcile_history_with_deadline(
                head,
                [],
                "review:",
                "review-locator",
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap_err()
            .code,
        "STORAGE_ENCRYPTED_PROFILE_INCOMPLETE"
    );
}
