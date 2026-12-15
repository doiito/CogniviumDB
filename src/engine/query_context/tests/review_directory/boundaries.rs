use super::*;

#[test]
fn original_candidates_deadline_and_device_scope_are_not_replaced_at_later_phases() {
    let (f, _) = review_fixture(2);
    f.db.checkpoint().unwrap();
    for mode in 0..3 {
        let mut ctx = context(&f, grant(), options()).unwrap();
        let (mut cursor, page) = first(&f, &mut ctx);
        let calls = authority::observation_point_calls();
        match mode {
            0 => {
                let left = ctx.work.remaining_candidates();
                ctx.work.consume_candidates(left).unwrap();
                assert!(
                    page.with_context(&f.db, &mut ctx, |ctx, p| f
                        .db
                        .observation_with_security_context(ctx, p.rows().next().unwrap().id))
                        .is_err()
                );
                assert_eq!(ctx.work.remaining_candidates(), 0);
            }
            1 => {
                assert!(
                    ctx.work
                        .shared()
                        .with_budget(|work| {
                            work.tighten_deadline(Deadline::after(Duration::ZERO));
                            Ok(())
                        })
                        .is_err()
                );
                assert!(matches!(ids(&page, &f.db), Err(Error::DeadlineExceeded)));
            }
            _ => {
                ctx.witness.io.seal().unwrap();
                assert!(ids(&page, &f.db).is_err());
            }
        }
        assert_eq!(authority::observation_point_calls(), calls);
        assert!(cursor.next_page(&f.db).is_err());
        assert!(cursor.next_page(&f.db).is_err());
        drop(cursor);
        drop(page);
        drop(ctx);
        assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
    }
}

#[test]
fn context_snapshot_bounds_and_open_owner_admission_fail_before_directory_work() {
    let (f, _) = review_fixture(2);
    let mut historical = options();
    historical.snapshot_seq = Some(1);
    let mut ctx = context(&f, grant(), historical).unwrap();
    let before = ctx.work.shared().snapshot().unwrap();
    assert!(matches!(
        f.db.open_review_directory_with_security_context(&mut ctx, request()),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(ctx.work.shared().snapshot().unwrap(), before);
    drop(ctx);
    let mut ctx = context(&f, grant(), options()).unwrap();
    for invalid in 0..6 {
        let mut req = request();
        match invalid {
            0 => req.max_rows = 0,
            1 => req.max_rows = 65,
            2 => req.max_scanned_ids = 4097,
            3 => req.max_materialized_bytes = 0,
            4 => req.max_materialized_bytes = usize::MAX,
            _ => {
                req.first_created_at = 1;
                req.last_created_at = 0;
            }
        }
        let before = ctx.work.shared().snapshot().unwrap();
        assert!(
            f.db.open_review_directory_with_security_context(&mut ctx, req)
                .is_err()
        );
        assert_eq!(ctx.work.shared().snapshot().unwrap(), before);
    }
    let before = ctx.work.shared().snapshot().unwrap();
    let memory = ctx.memory.clone();
    let competitor = memory
        .reserve(memory.usage().limit - memory.usage().used)
        .unwrap();
    assert!(matches!(
        f.db.open_review_directory_with_security_context(&mut ctx, request()),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(ctx.work.shared().snapshot().unwrap(), before);
    drop(competitor);
    drop(ctx);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn page_owner_refusal_precedes_source_advance_and_fences_shared_session() {
    let (f, _) = review_fixture(2);
    let mut ctx = context(&f, grant(), options()).unwrap();
    let (mut cursor, page) = first(&f, &mut ctx);
    let memory = ctx.memory.clone();
    let before = ctx.work.shared().snapshot().unwrap();
    let competitor = memory
        .reserve(memory.usage().limit - memory.usage().used)
        .unwrap();
    assert!(matches!(
        cursor.next_page(&f.db),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(ctx.work.shared().snapshot().unwrap(), before);
    drop(competitor);
    assert!(ids(&page, &f.db).is_err());
    assert!(cursor.next_page(&f.db).is_err());
    drop(cursor);
    drop(page);
    drop(ctx);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn substituted_work_memory_snapshot_or_payload_context_cannot_refill_a_page() {
    let (f, _) = review_fixture(2);
    for mode in 0..4 {
        let mut ctx = context(&f, grant(), options()).unwrap();
        let (mut cursor, page) = first(&f, &mut ctx);
        match mode {
            0 => {
                ctx.work = super::super::super::work::QueryWork::new(
                    ResourceBudget::new(65536, 64 * 1024 * 1024, options().deadline),
                    &ctx.memory,
                )
                .unwrap()
            }
            1 => ctx.memory = SharedMemoryBudget::new(64 * 1024 * 1024),
            2 => ctx.snapshot -= 1,
            _ => ctx.maximum_payload_bytes += 1,
        }
        let called = std::cell::Cell::new(false);
        assert!(matches!(
            page.with_context(&f.db, &mut ctx, |_, _| {
                called.set(true);
                Ok(())
            }),
            Err(Error::Forbidden)
        ));
        assert!(!called.get());
        assert!(cursor.next_page(&f.db).is_err());
        drop(cursor);
        drop(page);
        drop(ctx);
        assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
    }
}
