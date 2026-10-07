use super::*;
use std::time::Duration;

#[test]
fn clones_share_spending_and_error_paths_do_not_restore_allowance() {
    let memory = SharedMemoryBudget::new(4096);
    let budget =
        SharedResourceBudget::new(ResourceBudget::new(10, 100, Deadline::unbounded()), &memory)
            .unwrap();
    let other = budget.clone();
    assert!(budget.shares_account(&other));
    assert!(budget.shares_parent_memory(&memory));
    assert!(!budget.shares_parent_memory(&memory.child(4096)));
    budget
        .with_budget(|b| {
            b.consume_candidates(3)?;
            b.consume_io(60)
        })
        .unwrap();
    let error = other
        .with_budget::<()>(|b| {
            b.consume_candidates(2)?;
            Err(StableError::new("INJECTED", "after spending"))
        })
        .unwrap_err();
    assert_eq!(error.code, "INJECTED");
    assert_eq!(budget.snapshot().unwrap().remaining_candidates, 5);
    assert_eq!(budget.snapshot().unwrap().remaining_io_bytes, 40);
    assert!(other.with_budget(|b| b.consume_io(41)).is_err());
    assert_eq!(budget.snapshot().unwrap().remaining_io_bytes, 40);
    drop(budget);
    assert!(memory.usage().used > 0);
    drop(other);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn expired_and_underfunded_accounts_refuse_before_callback() {
    assert!(
        SharedResourceBudget::new(
            ResourceBudget::new(1, 1, Deadline::after(Duration::ZERO)),
            &SharedMemoryBudget::new(4096)
        )
        .is_err()
    );
    assert!(
        SharedResourceBudget::new(
            ResourceBudget::new(1, 1, Deadline::unbounded()),
            &SharedMemoryBudget::new(1)
        )
        .is_err()
    );
    let memory = SharedMemoryBudget::new(4096);
    let budget =
        SharedResourceBudget::new(ResourceBudget::new(1, 1, Deadline::unbounded()), &memory)
            .unwrap();
    assert!(
        budget
            .with_budget(|b| {
                *b = ResourceBudget::new(1, 1, Deadline::after(Duration::ZERO));
                Ok(())
            })
            .is_err()
    );
    assert_eq!(
        budget
            .with_budget::<()>(|_| panic!("expired callback"))
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
}

#[test]
fn refill_and_deadline_extension_fence_the_shared_account() {
    for case in 0..3 {
        let memory = SharedMemoryBudget::new(4096);
        let deadline = Deadline::after(Duration::from_secs(60));
        let budget =
            SharedResourceBudget::new(ResourceBudget::new(1, 1, deadline), &memory).unwrap();
        let error = budget
            .with_budget(|b| {
                *b = match case {
                    0 => ResourceBudget::new(2, 1, deadline),
                    1 => ResourceBudget::new(1, 2, deadline),
                    _ => ResourceBudget::new(1, 1, Deadline::unbounded()),
                };
                Ok(())
            })
            .unwrap_err();
        assert_eq!(error.code, "RESOURCE_BUDGET_CONTRACT");
        assert!(budget.snapshot().is_err());
        assert!(budget.clone().with_budget(|_| Ok(())).is_err());
        drop(budget);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn lock_contention_is_nonblocking_and_poison_cannot_reset_spending() {
    let memory = SharedMemoryBudget::new(4096);
    let budget =
        SharedResourceBudget::new(ResourceBudget::new(1, 1, Deadline::unbounded()), &memory)
            .unwrap();
    budget
        .with_budget(|_| {
            assert_eq!(budget.snapshot().unwrap_err().code, "RESOURCE_BUDGET_BUSY");
            Ok(())
        })
        .unwrap();
    let result =
        std::panic::catch_unwind(|| budget.with_budget::<()>(|_| panic!("injected panic")));
    assert!(result.is_err());
    assert_eq!(
        budget.snapshot().unwrap_err().code,
        "RESOURCE_BUDGET_POISONED"
    );
    drop(budget);
    assert_eq!(memory.usage().used, 0);
}
