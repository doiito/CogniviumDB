use super::super::compatibility::{checkpoint, data_tree, file_digest};
use super::*;
use cognivium_common::Digest;

#[test]
#[ignore = "requires actual source-bound post-label/pre-anchor daemon and sealed legacy baseline"]
fn actual_postlabel_preanchor_writer_accepts_baseline_and_rejects_registered_authority() {
    let binary =
        PathBuf::from(std::env::var_os("COGNIVIUM_ANCHOR_PREVIOUS_WRITER").expect("bound daemon"));
    let digest = std::env::var("COGNIVIUM_ANCHOR_PREVIOUS_BLAKE3").expect("bound digest");
    let baseline = PathBuf::from(
        std::env::var_os("COGNIVIUM_ANCHOR_COMPATIBILITY_BASELINE").expect("bound baseline"),
    );
    assert!(binary.is_absolute() && baseline.is_absolute());
    assert_eq!(
        Digest::from_blake3_bytes(file_digest(&binary)).value,
        digest
    );
    let positive = tempfile::tempdir().unwrap();
    copy_tree(&baseline, positive.path()).unwrap();
    let logs = tempfile::tempdir().unwrap();
    let (status, error) = checkpoint(&binary, positive.path(), logs.path());
    assert!(
        status.success(),
        "real post-label positive control: {error}"
    );
    let db = Database::open(test_config::bounded_database_fixture(positive.path())).unwrap();
    assert_eq!(security(&db).generation(), 2);
    assert_eq!(db.verify().unwrap().security_labels_checked, 1);
    drop(db);
    for phase in ["wal-only", "checkpoint-pack", "pack-tail"] {
        let root = tempfile::tempdir().unwrap();
        copy_tree(&baseline, root.path()).unwrap();
        let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
        assert_eq!(db.verify().unwrap().commit_seq, 3);
        if phase == "pack-tail" {
            db.checkpoint().unwrap();
        }
        db.bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
            .unwrap();
        if phase == "checkpoint-pack" {
            db.checkpoint().unwrap();
        }
        drop(db);
        // Qualify each exact phase with the current schema before invoking the
        // actual predecessor. This does not checkpoint or replace its WAL tail.
        let current = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
        assert_eq!(security(&current).generation(), 3);
        assert_eq!(current.verify().unwrap().commit_seq, 4);
        drop(current);
        let before = data_tree(root.path());
        let logs = tempfile::tempdir().unwrap();
        let (status, error) = checkpoint(&binary, root.path(), logs.path());
        assert!(
            !status.success(),
            "{phase}: pre-anchor writer ignored registration"
        );
        assert!(
            error.contains("Corruption")
                && error.contains("durable record JSON or label decoder bounds are invalid"),
            "{phase}: not schema rejection: {error}"
        );
        assert_eq!(
            before,
            data_tree(root.path()),
            "{phase}: rejected old writer changed authoritative data"
        );
        let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
        assert_eq!(security(&db).generation(), 3);
        assert!(
            db.state
                .read()
                .unwrap()
                .object_policies
                .anchor_authority("tenant-a")
                .unwrap()
                .is_some()
        );
        assert_eq!(db.verify().unwrap().security_labels_checked, 1);
    }
    assert_eq!(
        Digest::from_blake3_bytes(file_digest(&binary)).value,
        digest
    );
}
