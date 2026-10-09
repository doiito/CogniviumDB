use super::*;
use std::cell::Cell;
use std::time::Duration;

#[test]
fn whole_envelope_bound_and_last_owner_hold_parent_memory() {
    let parent = SharedMemoryBudget::new(1024);
    let child = parent.child(1024);
    let value = serde_json::json!({"rows":["知识"],"continuation":null});
    let expected = serde_json::to_vec(&value).unwrap();
    assert!(encode_governed(&value, &child, expected.len() - 1, Deadline::unbounded()).is_err());
    assert_eq!(parent.usage().used, 0);
    let bytes = encode_governed(&value, &child, expected.len(), Deadline::unbounded()).unwrap();
    assert_eq!(bytes.as_ref(), expected);
    let retained = parent.usage().used;
    assert!(retained >= bytes.len() + OWNER_POLICY_BYTES);
    let copy = bytes.clone();
    drop(bytes);
    drop(child);
    assert_eq!(parent.usage().used, retained);
    drop(copy);
    assert_eq!(parent.usage().used, 0);
}

struct Counting<'a>(&'a Cell<usize>);
impl Serialize for Counting<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        self.0.set(self.0.get() + 1);
        s.serialize_str("value")
    }
}

#[test]
fn refusal_before_allocation_or_second_pass_and_retry() {
    let calls = Cell::new(0);
    let parent = SharedMemoryBudget::new(1024);
    let child = parent.child(1024);
    let busy = parent.reserve(1024).unwrap();
    assert!(
        matches!(encode_governed(&Counting(&calls), &child, 100, Deadline::unbounded()),
        Err(Error::Backpressure { ref code, .. }) if code == "CONTROL_WIRE_MEMORY")
    );
    assert_eq!(calls.get(), 1);
    assert_eq!(child.usage().used, 0);
    drop(busy);
    drop(encode_governed(&Counting(&calls), &child, 100, Deadline::unbounded()).unwrap());
    assert_eq!(calls.get(), 3);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn deadline_refuses_before_first_pass() {
    let calls = Cell::new(0);
    let memory = SharedMemoryBudget::new(1024);
    assert!(matches!(
        encode_governed(
            &Counting(&calls),
            &memory,
            100,
            Deadline::after(Duration::ZERO)
        ),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(calls.get(), 0);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn growing_and_shrinking_second_pass_are_contract_errors() {
    struct Drift(Cell<bool>, bool);
    impl Serialize for Drift {
        fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
            let second = self.0.replace(true);
            s.serialize_str(if second == self.1 { "longer" } else { "x" })
        }
    }
    let memory = SharedMemoryBudget::new(1024);
    for direction in [false, true] {
        assert!(matches!(
            encode_governed(
                &Drift(Cell::new(false), direction),
                &memory,
                100,
                Deadline::unbounded()
            ),
            Err(Error::Corruption { .. })
        ));
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn second_pass_failure_releases_all_fees() {
    struct Failing(Cell<bool>);
    impl Serialize for Failing {
        fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
            if self.0.replace(true) {
                return Err(serde::ser::Error::custom("injected"));
            }
            s.serialize_u64(1)
        }
    }
    let memory = SharedMemoryBudget::new(1024);
    assert!(matches!(
        encode_governed(
            &Failing(Cell::new(false)),
            &memory,
            100,
            Deadline::unbounded()
        ),
        Err(Error::Serialization(_))
    ));
    assert_eq!(memory.usage().used, 0);
}
