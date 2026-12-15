use super::*;
#[test]
fn real_513_step_native_history_publishes_three_actual_cas_chunks_and_only_final_head_is_active() {
    let (_root, db, source) = fixture();
    for generation in 2..=514 {
        publish(&db, generation);
        if generation % 24 == 0 {
            db.checkpoint().unwrap();
        }
    }
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert!(
        matches!(db.activate_object_security_anchor(&principal(),&authority(),source.clone(),&mut work(),30_000),Err(Error::CodedConflict {code,..}) if code=="OBJECT_SECURITY_HISTORY_MAINTENANCE_REQUIRED")
    );
    let mut job = db
        .prepare_object_security_history(
            &db.trusted_host_security_history_maintenance(),
            &principal(),
            &authority(),
            source.clone(),
            work(),
        )
        .unwrap();
    let mut lengths = vec![];
    while let Some(chunk) = job.next_chunk(&db).unwrap() {
        lengths.push(chunk.proof(&db).unwrap().steps().len());
        let last = chunk.is_last();
        let candidates = job.remaining_candidates();
        let io = job.remaining_io_bytes();
        job.publish_chunk(&db, &source, chunk).unwrap();
        assert!(job.remaining_candidates() < candidates);
        assert!(job.remaining_io_bytes() < io);
        if !last {
            assert!(
                db.current_active_object_security(&principal(), source.clone(), 30_000)
                    .is_err()
            );
        }
    }
    assert_eq!(lengths, [256, 256, 1]);
    assert!(job.is_complete());
    assert_eq!(
        source
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .unwrap()
            .catalog_generation,
        4
    );
    db.current_active_object_security(&principal(), source, 30_000)
        .unwrap();
    assert!(
        fs::read_dir(db.config.data_dir.join("projection-scratch"))
            .unwrap()
            .next()
            .is_none()
    );
}
#[test]
fn different_provider_instance_and_native_advance_poison_long_recipe_without_granting_active() {
    let (root, db, source) = fixture();
    publish(&db, 2);
    let mut job = db
        .prepare_object_security_history(
            &db.trusted_host_security_history_maintenance(),
            &principal(),
            &authority(),
            source.clone(),
            work(),
        )
        .unwrap();
    let chunk = job.next_chunk(&db).unwrap().unwrap();
    let other = db
        .open_object_security_anchor_source(
            &root.path().join("source"),
            &authority(),
            Duration::from_secs(30),
            &mut work(),
        )
        .unwrap();
    other.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert!(job.publish_chunk(&db, &other, chunk).is_err());
    assert!(job.next_chunk(&db).is_err());
    assert_eq!(
        source
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .unwrap()
            .policy_generation,
        1
    );
    let mut job = db
        .prepare_object_security_history(
            &db.trusted_host_security_history_maintenance(),
            &principal(),
            &authority(),
            source.clone(),
            work(),
        )
        .unwrap();
    let chunk = job.next_chunk(&db).unwrap().unwrap();
    PUBLISHED.with(|slot| *slot.borrow_mut() = Some(Box::new(|db| publish(db, 3))));
    assert!(
        matches!(job.publish_chunk(&db,&source,chunk),Err(Error::CodedConflict {code,..}) if code=="OBJECT_SECURITY_ANCHOR_STAGED")
    );
    assert!(job.next_chunk(&db).is_err());
    assert!(
        db.current_active_object_security(&principal(), source, 30_000)
            .is_err()
    );
}
