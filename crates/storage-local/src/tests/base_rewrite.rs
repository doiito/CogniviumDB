use super::*;
use cognivium_common::ResourceBudget;

struct Prefix(bool);
impl ReversibleBaseCodec for Prefix {
    fn convert(&self, row: &PhysicalRow) -> Result<Option<Vec<u8>>> {
        assert_eq!(row.operation, RowOperation::Put);
        Ok((row.type_url == "pair" && !row.payload.starts_with(b"!"))
            .then(|| [b"!", row.payload.as_slice()].concat()))
    }
    fn restore(&self, row: &PhysicalRow) -> Result<Vec<u8>> {
        Ok(row.payload[usize::from(self.0)..].to_vec())
    }
}
fn budget() -> ResourceBudget {
    ResourceBudget::new(1024, 1 << 24, Deadline::unbounded())
}
fn key(s: &str) -> ResourceId {
    ResourceId::parse(s).unwrap()
}
fn value(storage: &LocalStorage, s: &str, seq: u64) -> Option<Vec<u8>> {
    storage
        .snapshot(CommitSeq(seq))
        .unwrap()
        .get(&key(s))
        .unwrap()
}
fn populate(storage: &LocalStorage) {
    publish(
        storage,
        1,
        &key("a"),
        "pair",
        MutationOperation::Put,
        b"first",
    );
    publish(
        storage,
        2,
        &key("a"),
        "pair",
        MutationOperation::Put,
        b"second",
    );
    publish(
        storage,
        3,
        &key("b"),
        "other",
        MutationOperation::Put,
        b"other",
    );
    publish(
        storage,
        4,
        &key("c"),
        "pair",
        MutationOperation::Put,
        b"last",
    );
    publish(
        storage,
        5,
        &key("c"),
        "pair",
        MutationOperation::Delete,
        b"",
    );
}

#[test]
fn versions_and_tombstones_survive_segment_replacement_pins_and_repeat() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(
        dir.path(),
        LocalStorageConfig {
            base_segment_target_rows: 1,
            ..Default::default()
        },
    )
    .unwrap();
    populate(&storage);
    let head = CommitSeq(5);
    assert_eq!(
        storage
            .rewrite_next_base(head, None, &Prefix(true), &mut budget())
            .unwrap_err()
            .code,
        "BASE_REWRITE_CONFLICT"
    );
    storage.checkpoint(head).unwrap();
    let pin = storage.snapshot(CommitSeq(2)).unwrap();
    let step = |cursor| {
        storage
            .rewrite_next_base(head, cursor, &Prefix(true), &mut budget())
            .unwrap()
    };
    let first = step(None);
    assert_eq!(
        (
            first.input_rows,
            first.changed_rows,
            first.original_payload_bytes,
            first.replacement_payload_bytes
        ),
        (2, 2, 11, 13)
    );
    assert!(first.output_bytes > 0);
    let second = step(Some(first.next.unwrap()));
    assert_eq!(second.generation, first.generation);
    assert_eq!((second.changed_rows, second.output_bytes), (0, 0));
    let last = step(Some(second.next.unwrap()));
    assert_eq!(last.changed_rows, 1);
    assert!(last.next.is_none());
    assert_eq!(
        storage
            .rewrite_next_base(head, first.next, &Prefix(true), &mut budget())
            .unwrap_err()
            .code,
        "BASE_REWRITE_CONFLICT"
    );
    assert_eq!(pin.get(&key("a")).unwrap().unwrap(), b"second");
    let again = step(None);
    assert_eq!(again.generation, last.generation);
    assert_eq!(again.output_bytes, 0);
    drop(pin);
    drop(storage);
    let reopened = LocalStorage::open(dir.path()).unwrap();
    assert_eq!(value(&reopened, "a", 1).unwrap(), b"!first");
    assert_eq!(value(&reopened, "a", 5).unwrap(), b"!second");
    assert_eq!(value(&reopened, "b", 5).unwrap(), b"other");
    assert_eq!(value(&reopened, "c", 4).unwrap(), b"!last");
    assert_eq!(value(&reopened, "c", 5), None);
}

#[test]
fn budgets_busy_stale_and_lossy_adapter_fail_before_switch() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    populate(&storage);
    let head = CommitSeq(5);
    storage.checkpoint(head).unwrap();
    let manifest = dir.path().join("base/MANIFEST.json");
    let before = fs::read(&manifest).unwrap();
    let step = |b: &mut ResourceBudget| storage.rewrite_next_base(head, None, &Prefix(true), b);
    let guard = storage.lock_maintenance().unwrap();
    assert_eq!(
        step(&mut budget()).unwrap_err().code,
        "STORAGE_MAINTENANCE_BUSY"
    );
    drop(guard);
    assert_eq!(
        storage
            .rewrite_next_base(CommitSeq(4), None, &Prefix(true), &mut budget())
            .unwrap_err()
            .code,
        "BASE_REWRITE_CONFLICT"
    );
    assert!(
        storage
            .rewrite_next_base(head, None, &Prefix(false), &mut budget())
            .is_err()
    );
    for (n, io) in [(0, 1 << 20), (5, 1 << 20), (100, 0)] {
        let error = step(&mut ResourceBudget::new(n, io, Deadline::unbounded())).unwrap_err();
        assert_eq!(error.code, "BUDGET_EXCEEDED");
    }
    let mut expired = ResourceBudget::new(100, 1 << 20, Deadline::after(std::time::Duration::ZERO));
    assert_eq!(step(&mut expired).unwrap_err().code, "DEADLINE_EXCEEDED");
    assert_eq!(fs::read(manifest).unwrap(), before);
    assert_eq!(value(&storage, "a", 5).unwrap(), b"second");
    let mut b = budget();
    let report = step(&mut b).unwrap();
    assert_eq!(b.remaining_candidates(), 1014);
    assert_eq!(
        (1 << 24) - b.remaining_io_bytes(),
        2 * report.input_bytes as u64 + 23
    );
    eprintln!("REWRITE {report:?}");
}

#[test]
fn fault_before_and_after_pointer_switch_reopens_whole_old_or_new_segment() {
    let _permit = crate::test_load_admission::physical_maintenance_permit();
    for (point, fenced, changed) in [
        (FaultPoint::FileSynced, false, false),
        (FaultPoint::BeforeReplace, true, false),
        (FaultPoint::BeforeInstall, true, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let storage = LocalStorage::open(dir.path()).unwrap();
        populate(&storage);
        let head = CommitSeq(5);
        storage.checkpoint(head).unwrap();
        storage
            .fault_controller()
            .arm(point, 1, FaultAction::Error)
            .unwrap();
        assert!(
            storage
                .rewrite_next_base(head, None, &Prefix(true), &mut budget())
                .is_err()
        );
        // The write fence starts immediately before the replace hook.
        assert_eq!(storage.publication_status().recovery_required, fenced);
        drop(storage);
        let storage = LocalStorage::open(dir.path()).unwrap();
        for (id, n, raw) in [("a", 1, "first"), ("a", 2, "second"), ("c", 4, "last")] {
            let encoded = format!("!{raw}");
            assert_eq!(
                value(&storage, id, n).unwrap(),
                if changed {
                    encoded.as_bytes()
                } else {
                    raw.as_bytes()
                }
            );
        }
        assert_eq!(value(&storage, "c", 5), None);
        let after = storage
            .rewrite_next_base(head, None, &Prefix(true), &mut budget())
            .unwrap();
        assert_eq!(after.changed_rows, if changed { 0 } else { 3 });
    }
}
