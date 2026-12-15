use super::*;
use std::cell::Cell;

#[test]
fn fallible_builder_reserves_exactly_before_invocation_and_releases_after_value() {
    let required = size_of::<Retained<Vec<u8>>>() + 4 * size_of::<usize>() + 32;
    let called = Cell::new(0);
    let short = SharedMemoryBudget::new(required - 1);
    assert!(
        Retained::try_new(&short, 32, || {
            called.set(called.get() + 1);
            Ok(vec![7u8; 32])
        })
        .is_err()
    );
    assert_eq!(called.get(), 0);
    assert_eq!(short.usage().used, 0);
    let exact = SharedMemoryBudget::new(required);
    let value = Retained::try_new(&exact, 32, || {
        called.set(called.get() + 1);
        Ok(vec![7u8; 32])
    })
    .unwrap();
    assert_eq!(called.get(), 1);
    assert_eq!(&**value, &[7u8; 32]);
    assert_eq!(exact.usage().used, required);
    drop(value);
    assert_eq!(exact.usage().used, 0);
}

#[test]
fn fallible_builder_error_and_unwind_release_all_parent_admission() {
    let parent = SharedMemoryBudget::new(4096);
    let child = parent.child(2048);
    let error = Retained::<Vec<u8>>::try_new(&child, 128, || {
        Err(StableError::new("CONTROLLED", "builder refused"))
    })
    .unwrap_err();
    assert_eq!(error.code, "CONTROLLED");
    assert_eq!(parent.usage().used, 0);
    assert_eq!(child.usage().used, 0);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = Retained::<Vec<u8>>::try_new(&child, 128, || panic!("controlled builder unwind"));
    }));
    assert!(result.is_err());
    assert_eq!(parent.usage().used, 0);
    assert_eq!(child.usage().used, 0);
    assert!(parent.usage().peak > 128);
}
