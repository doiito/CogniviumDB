use super::*;
use std::io::Write;

#[test]
fn parent_identity_is_closed_bounded_and_rejects_unknown_before_admission() {
    // Other valid parents may advance the global gate concurrently. Check the
    // same validate-before-enter path against an exclusively owned real gate.
    let isolated = ConcurrencyGate::new(CAPACITY, MAXIMUM_WAITERS).unwrap();
    let before = isolated.snapshot().unwrap();
    let entered = std::cell::Cell::new(0);
    let enter = || {
        entered.set(entered.get() + 1);
        isolated.acquire(MAXIMUM_WAIT)
    };
    for name in [
        "".to_owned(),
        "x".repeat(513),
        "unregistered-physical-parent".into(),
    ] {
        assert!(with_validated_parent(&name, enter).is_err());
    }
    assert_eq!(entered.get(), 0);
    assert_eq!(isolated.snapshot().unwrap(), before);
    let permit = with_validated_parent(members().first().unwrap(), enter)
        .unwrap()
        .unwrap();
    assert_eq!(entered.get(), 1);
    assert_eq!(isolated.snapshot().unwrap().active, 1);
    drop(permit);
    let after = isolated.snapshot().unwrap();
    assert_eq!(after.active, 0);
    assert_eq!(after.admissions_total, 1);
}

#[test]
fn complete_admission_counter_frame_fits_with_worst_escaped_parent_identity() {
    struct Writer {
        calls: usize,
        bytes: Vec<u8>,
    }
    impl Write for Writer {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.calls += 1;
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let snapshot = ConcurrencyGateSnapshot {
        capacity: usize::MAX,
        maximum_waiters: usize::MAX,
        active: usize::MAX,
        waiting: usize::MAX,
        peak_active: usize::MAX,
        peak_waiting: usize::MAX,
        admissions_total: u64::MAX,
        contended_admissions_total: u64::MAX,
    };
    let name = "\0".repeat(512);
    let row = record(
        "admit",
        &name,
        u64::MAX,
        Some(true),
        Some(u64::MAX),
        snapshot,
    );
    let mut writer = Writer {
        calls: 0,
        bytes: Vec::new(),
    };
    super::super::test_native_phase::write_frame(&mut writer, PREFIX, &row).unwrap();
    assert_eq!(writer.calls, 1);
    assert!(writer.bytes.len() <= 4096);
    let parsed: serde_json::Value = serde_json::from_slice(&writer.bytes[PREFIX.len()..]).unwrap();
    assert_eq!(parsed["test"], name);
    assert_eq!(parsed["ticket"].as_u64(), Some(u64::MAX));
}
