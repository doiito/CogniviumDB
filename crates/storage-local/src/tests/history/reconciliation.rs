use std::time::Duration;

use cognivium_common::Deadline;
use cognivium_storage_api::Checkpoint;

use super::*;

const PREFIX: &str = "review:";
const TYPE_URL: &str = "review-locator";

fn scoped_row(
    id: &str,
    seq: u64,
    operation: MutationOperation,
    value: &[u8],
) -> Result<HistoryMutation> {
    let mut row = entry(id, seq, value)?;
    row.mutation.type_url = TYPE_URL.into();
    row.mutation.operation = operation;
    Ok(row)
}

fn reconcile(
    storage: &LocalStorage,
    head: u64,
    history: impl IntoIterator<Item = Result<HistoryMutation>>,
) -> Result<Checkpoint> {
    storage.reconcile_history_with_deadline(
        CommitSeq(head),
        history,
        PREFIX,
        TYPE_URL,
        Deadline::after(Duration::from_secs(30)),
    )
}

fn manifest(directory: &tempfile::TempDir) -> Vec<u8> {
    fs::read(directory.path().join("base/MANIFEST.json")).unwrap()
}

#[test]
fn reconciliation_preserves_old_pins_and_installs_exact_history_with_the_marker() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    let replaced = ResourceId::parse("review:a").unwrap();
    let added = ResourceId::parse("review:b").unwrap();
    let other = ResourceId::parse("other").unwrap();
    let coverage = ResourceId::parse("meta:coverage").unwrap();
    publish(
        &storage,
        1,
        &replaced,
        TYPE_URL,
        MutationOperation::Put,
        b"first",
    );
    publish(
        &storage,
        2,
        &other,
        "unrelated",
        MutationOperation::Put,
        b"other",
    );
    publish(
        &storage,
        3,
        &replaced,
        TYPE_URL,
        MutationOperation::Delete,
        b"",
    );
    storage.checkpoint(CommitSeq(3)).unwrap();
    let old_history = storage.snapshot(CommitSeq(1)).unwrap();
    let old_head = storage.snapshot(CommitSeq(3)).unwrap();

    reconcile(
        &storage,
        3,
        [
            entry(coverage.as_str(), 3, b"complete"),
            scoped_row(replaced.as_str(), 1, MutationOperation::Put, b"first"),
            scoped_row(replaced.as_str(), 3, MutationOperation::Delete, b""),
            scoped_row(added.as_str(), 2, MutationOperation::Put, b"backfilled"),
        ],
    )
    .unwrap();

    assert_eq!(
        old_history.get(&replaced).unwrap().as_deref(),
        Some(b"first".as_slice())
    );
    assert!(old_head.get(&coverage).unwrap().is_none());
    assert!(old_head.get(&added).unwrap().is_none());
    drop((old_history, old_head, storage));
    let reopened = LocalStorage::open(directory.path()).unwrap();
    let at_two = reopened.snapshot(CommitSeq(2)).unwrap();
    assert_eq!(
        at_two.get(&added).unwrap().as_deref(),
        Some(b"backfilled".as_slice())
    );
    assert!(at_two.get(&coverage).unwrap().is_none());
    let head = reopened.snapshot(CommitSeq(3)).unwrap();
    assert_eq!(
        head.get(&coverage).unwrap().as_deref(),
        Some(b"complete".as_slice())
    );
    assert_eq!(
        head.get(&other).unwrap().as_deref(),
        Some(b"other".as_slice())
    );
    assert!(head.get(&replaced).unwrap().is_none());
}

#[test]
fn reconciliation_rejects_any_unmatched_managed_version_including_tombstones() {
    for (key, kind, operation) in [
        ("review:z", "incorrect-type", MutationOperation::Put),
        ("unknown:z", TYPE_URL, MutationOperation::Put),
        ("review:z", TYPE_URL, MutationOperation::Delete),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalStorage::open(directory.path()).unwrap();
        let payload = if operation == MutationOperation::Put {
            b"orphan".as_slice()
        } else {
            b"".as_slice()
        };
        publish(
            &storage,
            1,
            &ResourceId::parse(key).unwrap(),
            kind,
            operation,
            payload,
        );
        storage.checkpoint(CommitSeq(1)).unwrap();
        let before = manifest(&directory);
        let error = reconcile(&storage, 1, [entry("meta:coverage", 1, b"unproven")]).unwrap_err();
        assert_eq!(error.code, "STORAGE_CORRUPT");
        assert!(error.message.contains("no reconstructed version"));
        assert_eq!(manifest(&directory), before);
        let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
        assert!(
            snapshot
                .get(&ResourceId::parse("meta:coverage").unwrap())
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn reconciliation_rejects_conflicting_bytes_and_malformed_new_bindings() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    let id = ResourceId::parse("review:a").unwrap();
    publish(&storage, 1, &id, TYPE_URL, MutationOperation::Put, b"first");
    storage.checkpoint(CommitSeq(1)).unwrap();
    let before = manifest(&directory);
    for (input, reason) in [
        (
            scoped_row(id.as_str(), 1, MutationOperation::Put, b"different"),
            "conflicts",
        ),
        (
            entry(id.as_str(), 1, b"first"),
            "invalid projection binding",
        ),
        (
            scoped_row("other", 1, MutationOperation::Put, b"wrong"),
            "invalid projection binding",
        ),
    ] {
        let error = reconcile(&storage, 1, [input]).unwrap_err();
        assert_eq!(error.code, "STORAGE_CORRUPT");
        assert!(error.message.contains(reason));
        assert_eq!(manifest(&directory), before);
    }
}

#[test]
fn reconciliation_rejects_terminal_source_validation_failure_before_publication() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    let id = ResourceId::parse("review:a").unwrap();
    publish(&storage, 1, &id, TYPE_URL, MutationOperation::Put, b"first");
    storage.checkpoint(CommitSeq(1)).unwrap();
    let before = manifest(&directory);
    let error = reconcile(
        &storage,
        1,
        [
            entry("meta:coverage", 1, b"unproven"),
            scoped_row(id.as_str(), 1, MutationOperation::Put, b"first"),
            Err(StableError::new(
                "SOURCE_VALIDATION_FAILED",
                "terminal sort receipt",
            )),
        ],
    )
    .unwrap_err();
    assert_eq!(error.code, "SOURCE_VALIDATION_FAILED");
    assert_eq!(manifest(&directory), before);
    drop(storage);
    let reopened = LocalStorage::open(directory.path()).unwrap();
    let snapshot = reopened.snapshot(CommitSeq(1)).unwrap();
    assert_eq!(
        snapshot.get(&id).unwrap().as_deref(),
        Some(b"first".as_slice())
    );
    assert!(
        snapshot
            .get(&ResourceId::parse("meta:coverage").unwrap())
            .unwrap()
            .is_none()
    );
}
