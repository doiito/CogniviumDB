use super::*;
use cognivium_common::ResourceBudgetSnapshot;

fn snapshot(work: &super::super::work::QueryWork) -> ResourceBudgetSnapshot {
    work.with(|budget| Ok(ResourceBudgetSnapshot::from(&*budget)))
        .unwrap()
}

#[test]
fn policy_debits_point_and_authorization_continue_the_same_owned_account() {
    let f = fixture();
    let o = options();
    let mut ctx = context(&f, grant(), o).unwrap();
    let peer = ctx.work.clone();
    let initial = snapshot(&peer);
    assert_eq!(initial.remaining_candidates, o.maximum_candidates - 1);
    assert!(initial.remaining_io_bytes < o.maximum_io_bytes);
    let point =
        f.db.resource_with_security_context(&mut ctx, &target("labeled"))
            .unwrap();
    let after_point = snapshot(&peer);
    assert!(after_point.remaining_candidates < initial.remaining_candidates);
    assert!(after_point.remaining_io_bytes < initial.remaining_io_bytes);
    let authorization =
        f.db.authorize_query_object_fields(&mut ctx, &target("labeled"), &["id"])
            .unwrap();
    let after_authorization = snapshot(&peer);
    assert!(after_authorization.remaining_candidates < after_point.remaining_candidates);
    assert!(after_authorization.remaining_io_bytes < after_point.remaining_io_bytes);
    assert_eq!(after_authorization.deadline, initial.deadline);
    peer.consume_candidates(after_authorization.remaining_candidates)
        .unwrap();
    assert!(matches!(
        f.db.resource_with_security_context(&mut ctx, &target("labeled")),
        Err(Error::Backpressure { code, .. }) if code == "SECURITY_QUERY_BUDGET"
    ));
    assert!(matches!(
        f.db.authorize_query_object_fields(&mut ctx, &target("labeled"), &["id"]),
        Err(Error::Backpressure { code, .. }) if code == "SECURITY_QUERY_BUDGET"
    ));
    assert_eq!(snapshot(&peer).remaining_candidates, 0);
    drop(ctx);
    drop(point);
    drop(authorization);
    assert!(f.db.metrics().unwrap().query_result_memory.used > 0);
    drop(peer);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn failed_engine_operation_keeps_debits_and_unwind_poisons_continuations() {
    let f = fixture();
    let mut ctx = context(&f, grant(), options()).unwrap();
    let peer = ctx.work.clone();
    let before = snapshot(&peer);
    assert!(matches!(
        peer.with::<()>(|budget| {
            budget.consume_candidates(2).map_err(budget_error)?;
            budget.consume_io(3).map_err(budget_error)?;
            Err(Error::Forbidden)
        }),
        Err(Error::Forbidden)
    ));
    let after = snapshot(&ctx.work);
    assert_eq!(after.remaining_candidates, before.remaining_candidates - 2);
    assert_eq!(after.remaining_io_bytes, before.remaining_io_bytes - 3);
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _: Result<()> = peer.with(|budget| {
            budget.consume_candidates(1).map_err(budget_error)?;
            panic!("injected query continuation unwind")
        });
    }));
    assert!(panic.is_err());
    assert!(matches!(
        f.db.resource_with_security_context(&mut ctx, &target("labeled")),
        Err(Error::Backpressure { code, .. }) if code == "SECURITY_QUERY_BUDGET"
    ));
    assert!(peer.with(|_| Ok(())).is_err());
    drop(ctx);
    drop(peer);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn continuation_deadline_tightening_is_seen_by_original_point_reader() {
    let f = fixture();
    let mut ctx = context(&f, grant(), options()).unwrap();
    let peer = ctx.work.clone();
    assert!(matches!(
        peer.with(|budget| {
            budget.tighten_deadline(Deadline::after(Duration::ZERO));
            Ok(())
        }),
        Err(Error::DeadlineExceeded)
    ));
    assert!(matches!(
        f.db.resource_with_security_context(&mut ctx, &target("labeled")),
        Err(Error::DeadlineExceeded)
    ));
    drop(ctx);
    drop(peer);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn transfer_owner_exact_one_short_keeps_original_debits_and_parent_charge() {
    use super::super::work::QueryWork;
    let mut original = ResourceBudget::new(7, 11, options().deadline);
    original.consume_candidates(2).unwrap();
    original.consume_io(3).unwrap();
    let probe = SharedMemoryBudget::new(4096);
    let probe_work = QueryWork::new(original.clone(), &probe).unwrap();
    let bytes = probe.usage().used;
    drop(probe_work);
    for cap in [bytes - 1, bytes] {
        let parent = SharedMemoryBudget::new(bytes);
        let memory = parent.child(cap);
        let result = QueryWork::new(original.clone(), &memory);
        if cap < bytes {
            assert_eq!(result.unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
        } else {
            let work = result.unwrap();
            assert_eq!(snapshot(&work).remaining_candidates, 5);
            assert_eq!(snapshot(&work).remaining_io_bytes, 8);
            assert_eq!(snapshot(&work).deadline, original.deadline());
            let peer = work.clone();
            drop(work);
            assert_eq!(parent.usage().used, bytes);
            drop(peer);
        }
        assert_eq!(parent.usage().used, 0);
        assert_eq!(memory.usage().used, 0);
    }
}
