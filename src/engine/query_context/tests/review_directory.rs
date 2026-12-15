use super::super::review_directory::{
    ReviewDirectoryOptions, WitnessedReviewDirectoryCursor, WitnessedReviewDirectoryPage,
};
use super::*;
mod boundaries;
mod revocation;

fn request() -> ReviewDirectoryOptions<'static> {
    ReviewDirectoryOptions {
        status: ObservationStatus::ReviewRequired,
        first_created_at: i64::MIN,
        last_created_at: i64::MAX,
        after: None,
        max_rows: 1,
        max_scanned_ids: 1,
        max_materialized_bytes: 1024 * 1024,
    }
}
fn review_fixture(count: usize) -> (Fixture, Vec<String>) {
    let mut ids = Vec::new();
    let f = fixture_with_config_and_pre_anchor(
        |c| {
            c.observation_quarantine.review_ttl = None;
            c.observation_quarantine.rejected_ttl = None;
            c.storage.columnar.max_cached_row_group_bytes = 1;
        },
        |db| {
            for i in 0..count {
                let mut input = crate::engine::tests::input();
                input.confidence = 0.7;
                let created = db
                    .ingest("tenant-a", &format!("directory-{i}"), input)
                    .unwrap();
                let target = ObjectLabelTarget {
                    kind: ObjectKind::Observation,
                    id: created.external_observation_id.clone(),
                };
                db.update_object_labels(
                    &object_authorization::label_principal(),
                    &format!("directory-label-{i}"),
                    &ObjectLabelUpdateRequest {
                        target,
                        expected_object_version: created.commit_seq,
                        expected_object_commit: created.commit_seq,
                        expected_revision: None,
                        metadata: ObjectLabelMetadata {
                            workspace: Some("space-a".into()),
                            owner: Some("owner-a".into()),
                            classification: Some("private".into()),
                            source: Some("ingest".into()),
                            labels: BTreeMap::new(),
                            denied: false,
                        },
                        deadline_ms: 30000,
                    },
                )
                .unwrap();
                ids.push(created.external_observation_id);
            }
        },
    );
    (f, ids)
}
fn open(f: &Fixture, ctx: &mut SecurityQueryContext) -> WitnessedReviewDirectoryCursor {
    f.db.open_review_directory_with_security_context(ctx, request())
        .unwrap()
}
fn first(
    f: &Fixture,
    ctx: &mut SecurityQueryContext,
) -> (WitnessedReviewDirectoryCursor, WitnessedReviewDirectoryPage) {
    let mut cursor = open(f, ctx);
    let page = cursor.next_page(&f.db).unwrap().unwrap();
    (cursor, page)
}
fn ids(page: &WitnessedReviewDirectoryPage, db: &Database) -> Result<Vec<String>> {
    page.with_rows(db, |p| Ok(p.rows().map(|row| row.id.to_owned()).collect()))
}

#[test]
fn same_context_directory_then_whole_object_point_uses_one_work_and_io_scope() {
    let (f, expected) = review_fixture(2);
    f.db.checkpoint().unwrap();
    let mut ctx = context(&f, grant(), options()).unwrap();
    let before = ctx.work.shared().snapshot().unwrap();
    let calls = authority::observation_point_calls();
    let mut cursor = open(&f, &mut ctx);
    let page = cursor.next_page(&f.db).unwrap().unwrap();
    assert_eq!(authority::observation_point_calls(), calls);
    let after_directory = ctx.work.shared().snapshot().unwrap();
    assert!(after_directory.remaining_candidates < before.remaining_candidates);
    assert!(after_directory.remaining_io_bytes < before.remaining_io_bytes);
    let point = page
        .with_context(&f.db, &mut ctx, |ctx, p| {
            f.db.observation_with_security_context(ctx, p.rows().next().unwrap().id)
        })
        .unwrap();
    assert!(expected.contains(&point.value(&f.db).unwrap().id));
    assert_eq!(authority::observation_point_calls(), calls + 1);
    assert!(
        ctx.work.shared().snapshot().unwrap().remaining_candidates
            < after_directory.remaining_candidates
    );
    assert!(ctx.witness.io.receipt().unwrap().admitted_data_bytes > 0);
    drop(cursor);
    drop(page);
    drop(ctx);
    assert!(point.value(&f.db).is_ok());
    drop(point);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn eof_cancel_and_context_drop_keep_owned_pages_and_the_same_witness_until_last_drop() {
    let (f, expected) = review_fixture(2);
    let mut ctx = context(&f, grant(), options()).unwrap();
    let mut cursor = open(&f, &mut ctx);
    drop(ctx);
    let first_owned = cursor.next_page(&f.db).unwrap().unwrap();
    let second = cursor.next_page(&f.db).unwrap().unwrap();
    assert!(cursor.next_page(&f.db).unwrap().is_none());
    assert!(cursor.next_page(&f.db).unwrap().is_none());
    drop(cursor);
    let mut all = ids(&first_owned, &f.db).unwrap();
    all.extend(ids(&second, &f.db).unwrap());
    all.sort();
    let mut expected = expected;
    expected.sort();
    assert_eq!(all, expected);
    assert!(!format!("{first_owned:?}").contains("tenant-a"));
    drop(first_owned);
    assert!(f.db.metrics().unwrap().query_result_memory.used > 0);
    drop(second);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
    let mut ctx = context(&f, grant(), options()).unwrap();
    let (cursor, page) = first(&f, &mut ctx);
    drop(cursor);
    drop(ctx);
    assert!(ids(&page, &f.db).is_ok());
    drop(page);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn callback_error_unwind_and_reentrant_use_permanently_fence_cursor_and_pages() {
    let (f, _) = review_fixture(2);
    for mode in 0..3 {
        let mut ctx = context(&f, grant(), options()).unwrap();
        let (mut cursor, page) = first(&f, &mut ctx);
        match mode {
            0 => assert!(matches!(
                page.with_rows::<()>(&f.db, |_| Err(Error::Forbidden)),
                Err(Error::Forbidden)
            )),
            1 => assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| page
                    .with_rows::<()>(&f.db, |_| panic!("injected directory callback unwind"))))
                .is_err()
            ),
            _ => assert!(
                page.with_rows(&f.db, |_| page.with_rows(&f.db, |_| Ok(())))
                    .is_err()
            ),
        }
        assert!(ids(&page, &f.db).is_err());
        assert!(cursor.next_page(&f.db).is_err());
        assert!(cursor.next_page(&f.db).is_err());
        drop(page);
        drop(cursor);
        drop(ctx);
        assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
    }
}

#[test]
fn page_rejects_a_fresh_context_and_a_foreign_database_without_releasing_ids() {
    let (f, _) = review_fixture(2);
    let mut ctx = context(&f, grant(), options()).unwrap();
    let (mut cursor, page) = first(&f, &mut ctx);
    let mut fresh = context(&f, grant(), options()).unwrap();
    let called = std::cell::Cell::new(false);
    assert!(matches!(
        page.with_context(&f.db, &mut fresh, |_, _| {
            called.set(true);
            Ok(())
        }),
        Err(Error::Forbidden)
    ));
    assert!(!called.get());
    assert!(cursor.next_page(&f.db).is_err());
    drop(page);
    drop(cursor);
    drop(ctx);
    drop(fresh);
    let foreign = fixture();
    let mut ctx = context(&f, grant(), options()).unwrap();
    let (mut cursor, page) = first(&f, &mut ctx);
    assert!(
        page.with_rows(&foreign.db, |_| {
            called.set(true);
            Ok(())
        })
        .is_err()
    );
    assert!(!called.get());
    assert!(cursor.next_page(&f.db).is_err());
}

#[test]
fn ordinary_business_writes_keep_old_current_pin_and_new_context_sees_promotion() {
    let (f, expected) = review_fixture(2);
    let mut ctx = context(&f, grant(), options()).unwrap();
    let (mut cursor, page) = first(&f, &mut ctx);
    let commit = f.db.state.read().unwrap().knowledge.observations[&expected[0]].commit_seq;
    f.db.promote(
        "tenant-a",
        &expected[0],
        "directory-promote",
        &PromotionRequest {
            expected_commit_seq: commit,
            reviewer: "reviewer".into(),
            reason: "accepted".into(),
        },
    )
    .unwrap();
    f.db.checkpoint().unwrap();
    let mut old = ids(&page, &f.db).unwrap();
    while let Some(next) = cursor.next_page(&f.db).unwrap() {
        old.extend(ids(&next, &f.db).unwrap());
    }
    old.sort();
    let mut expected = expected;
    expected.sort();
    assert_eq!(old, expected);
    let mut fresh = context(&f, grant(), options()).unwrap();
    let mut req = request();
    req.status = ObservationStatus::Committed;
    let mut current =
        f.db.open_review_directory_with_security_context(&mut fresh, req)
            .unwrap();
    assert_eq!(
        current
            .next_page(&f.db)
            .unwrap()
            .unwrap()
            .with_rows(&f.db, |p| Ok(p.rows().len()))
            .unwrap(),
        1
    );
}
