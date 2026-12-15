use super::*;

#[test]
fn identity_revocation_before_open_advance_and_consumption_never_revives_after_recovery() {
    for phase in 0..3 {
        let (f, _) = review_fixture(2);
        let mut ctx = context(&f, grant(), options()).unwrap();
        if phase == 0 {
            assert!(f.issuer.invalidate());
            assert!(f.issuer.recover());
            assert!(
                f.db.open_review_directory_with_security_context(&mut ctx, request())
                    .is_err()
            );
        } else {
            let mut cursor = open(&f, &mut ctx);
            let page = if phase == 2 {
                cursor.next_page(&f.db).unwrap()
            } else {
                None
            };
            assert!(f.issuer.invalidate());
            assert!(f.issuer.recover());
            if let Some(page) = page {
                assert!(ids(&page, &f.db).is_err());
                assert!(ids(&page, &f.db).is_err());
            }
            assert!(cursor.next_page(&f.db).is_err());
            assert!(cursor.next_page(&f.db).is_err());
        }
        drop(ctx);
        assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
    }
}

#[test]
fn identity_change_after_storage_open_or_advance_drops_unpublished_cursor_or_page() {
    let (f, _) = review_fixture(2);
    let mut ctx = context(&f, grant(), options()).unwrap();
    let issuer = f.issuer.clone();
    super::super::super::review_directory::set_storage_hook(Box::new(move |_| {
        assert!(issuer.invalidate());
    }));
    assert!(matches!(
        f.db.open_review_directory_with_security_context(&mut ctx, request()),
        Err(Error::Forbidden)
    ));
    drop(ctx);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
    assert!(f.issuer.recover());
    let mut ctx = context(&f, grant(), options()).unwrap();
    let mut cursor = open(&f, &mut ctx);
    let issuer = f.issuer.clone();
    super::super::super::review_directory::set_storage_hook(Box::new(move |_| {
        assert!(issuer.invalidate());
    }));
    assert!(matches!(cursor.next_page(&f.db), Err(Error::Forbidden)));
    assert!(f.issuer.recover());
    assert!(cursor.next_page(&f.db).is_err());
    drop(cursor);
    drop(ctx);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn callback_identity_change_cannot_publish_owned_business_result_and_fences_siblings() {
    let (f, _) = review_fixture(2);
    let mut ctx = context(&f, grant(), options()).unwrap();
    let (mut cursor, page) = first(&f, &mut ctx);
    assert!(matches!(
        page.with_context(&f.db, &mut ctx, |ctx, p| {
            let object =
                f.db.observation_with_security_context(ctx, p.rows().next().unwrap().id)?;
            assert!(f.issuer.invalidate());
            Ok(object)
        }),
        Err(Error::Forbidden)
    ));
    assert!(f.issuer.recover());
    assert!(cursor.next_page(&f.db).is_err());
    assert!(ids(&page, &f.db).is_err());
    drop(cursor);
    drop(page);
    drop(ctx);
    assert_eq!(f.db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn source_floor_failure_same_head_recovery_and_policy_revoke_close_existing_pages() {
    let (f, _) = review_fixture(2);
    let mut ctx = context(&f, grant(), options()).unwrap();
    let (mut cursor, page) = first(&f, &mut ctx);
    let head = fs::read_dir(f._root.path().join("source"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|p| p.is_dir())
        .unwrap()
        .join("HEAD");
    let saved = head.with_extension("saved");
    fs::rename(&head, &saved).unwrap();
    let mut maintenance = ResourceBudget::new(65536, 256 * 1024 * 1024, options().deadline);
    assert!(
        f.source
            .refresh_tenant("tenant-a", &mut maintenance)
            .is_err()
    );
    assert!(ids(&page, &f.db).is_err());
    fs::rename(&saved, &head).unwrap();
    f.source
        .refresh_tenant("tenant-a", &mut maintenance)
        .unwrap();
    assert!(ids(&page, &f.db).is_err());
    assert!(cursor.next_page(&f.db).is_err());
    drop(cursor);
    drop(page);
    drop(ctx);
    let mut ctx = context(&f, grant(), options()).unwrap();
    let (mut cursor, page) = first(&f, &mut ctx);
    let lease = f.db.current_object_policy(&manager(), 30000).unwrap();
    let mut doc: serde_json::Value = serde_json::from_str(lease.document()).unwrap();
    doc["generation"] = 2.into();
    doc["rules"][1]["effect"] = "deny".into();
    f.db.publish_object_policy(
        &manager(),
        "directory-revoke",
        &ObjectPolicyPublishRequest {
            document: doc.to_string(),
            expected_generation: Some(1),
            deadline_ms: 30000,
        },
    )
    .unwrap();
    assert!(ids(&page, &f.db).is_err());
    assert!(cursor.next_page(&f.db).is_err());
}

#[test]
fn whole_object_denial_in_original_context_precedes_observation_business_point() {
    let (f, _) = review_fixture(2);
    let mut denied = grant();
    denied.workspace = Some("foreign-workspace".into());
    let mut ctx = context(&f, denied, options()).unwrap();
    let (mut cursor, page) = first(&f, &mut ctx);
    let calls = authority::observation_point_calls();
    assert!(matches!(
        page.with_context(&f.db, &mut ctx, |ctx, p| f
            .db
            .observation_with_security_context(ctx, p.rows().next().unwrap().id)),
        Err(Error::Forbidden)
    ));
    assert_eq!(authority::observation_point_calls(), calls);
    assert!(cursor.next_page(&f.db).is_err());
}
