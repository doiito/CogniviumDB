use super::*;

#[test]
fn original_deadline_parent_memory_and_cumulative_ledger_survive_chunk_boundaries() {
    let (_root, db, floors) = fixture(3);
    let mut job = prepare(&db, floors.clone());
    let candidates = job.remaining_candidates();
    let io = job.remaining_io_bytes();
    let chunk = job.next_chunk(&db).unwrap().unwrap();
    assert_eq!(job.remaining_candidates(), candidates - 7); // 3 rows, terminator, 3 proof steps
    assert_eq!(job.remaining_io_bytes(), io - 3 * 104);
    assert!(
        chunk
            .proof(&db)
            .unwrap()
            .shares_memory_account(db.resource_governor.retained_memory())
    );
    confirm(&db, &floors, &chunk);
    job.work.tighten_deadline(Deadline::after(Duration::ZERO));
    assert!(matches!(
        job.acknowledge_published(&db, chunk),
        Err(Error::DeadlineExceeded)
    ));
    assert!(job.next_chunk(&db).is_err());

    let mut job = prepare(&db, floors.clone());
    let chunk = job.next_chunk(&db).unwrap().unwrap();
    job.work.tighten_deadline(Deadline::after(Duration::ZERO));
    assert!(matches!(job.next_chunk(&db), Err(Error::DeadlineExceeded)));
    assert!(chunk.proof(&db).is_err());

    let memory = db.resource_governor.retained_memory();
    let before = memory.usage().used;
    let pressure = memory.reserve(memory.usage().limit - before).unwrap();
    assert!(
        db.prepare_object_security_history(
            &db.trusted_host_security_history_maintenance(),
            &principal(),
            &authority(),
            floors,
            work()
        )
        .is_err()
    );
    drop(pressure);
    assert_eq!(memory.usage().used, before);
}

#[test]
fn wrong_recipe_unrelated_catalog_updates_and_untrusted_management_inputs_are_distinguished() {
    let (_root, db, floors) = fixture(3);
    let mut first = prepare(&db, floors.clone());
    let chunk = first.next_chunk(&db).unwrap().unwrap();
    // Test-only cursor release permits a second identity on the same instance;
    // normal production admission keeps this scratch root exclusive.
    drop(first.cursor.take());
    let mut second = prepare(&db, floors.clone());
    let other = second.next_chunk(&db).unwrap().unwrap();
    confirm(&db, &floors, &chunk);
    assert!(first.acknowledge_published(&db, other).is_err());
    assert!(chunk.proof(&db).is_err());

    // A fresh source receipt may include another tenant's catalog publication.
    let (_root, db, floors) = fixture(3);
    let mut job = prepare(&db, floors.clone());
    {
        let mut f = floors.value.lock().unwrap();
        f.catalog_generation += 9;
        f.catalog_digest = [9; 32];
    }
    let chunk = job.next_chunk(&db).unwrap().unwrap();
    confirm(&db, &floors, &chunk);
    job.acknowledge_published(&db, chunk).unwrap();
    assert!(job.is_complete());

    for (subject, workspace, tenant, selected) in [
        ("stranger", None, "tenant-a", "control-a"),
        ("admin", Some("private"), "tenant-a", "control-a"),
        ("admin", None, "tenant-b", "control-a"),
        ("admin", None, "tenant-a", "control-b"),
    ] {
        let p = ObjectPolicyPrincipal::bootstrap(
            tenant,
            subject,
            7,
            [0x51; 32],
            ObjectPolicyRequestScope {
                agent: None,
                purpose: None,
                workspace,
            },
        )
        .unwrap();
        assert!(
            db.prepare_object_security_history(
                &db.trusted_host_security_history_maintenance(),
                &p,
                &ObjectSecurityAnchorAuthority::trusted_host(selected).unwrap(),
                floors.clone(),
                work()
            )
            .is_err()
        );
    }
}

fn replace_cursor(
    db: &Database,
    job: &mut PreparedObjectSecurityHistory,
    records: Vec<cognivium_external_sort::SortRecord>,
) {
    drop(job.cursor.take());
    let runtime = db.projection_migration.as_ref().unwrap();
    let plan = SortPlan::build(
        shape(records.len() as u64).unwrap(),
        runtime.config().sort_policy,
    )
    .unwrap();
    let admission = ExternalSortAdmissionPlan::build(plan, Some(runtime.page_codecs())).unwrap();
    let mut sorter = ExternalSorter::create_with_runtime(
        runtime.scratch(),
        admission,
        runtime.page_codecs(),
        runtime.memory(),
        runtime.config().scratch_emergency_reserve_bytes,
    )
    .unwrap();
    job.telemetry = sorter.io_telemetry();
    for record in records {
        sorter.push(record).unwrap();
    }
    job.cursor = Some(
        sorter
            .finish()
            .unwrap()
            .into_iter(job.work.deadline())
            .unwrap(),
    );
}

#[test]
fn authenticated_spool_rejects_valid_transport_truncation_excess_and_reordered_rows_before_exposing_prefix()
 {
    let (_root, db, floors) = fixture(3);
    for mode in 0..4 {
        let mut job = prepare(&db, floors.clone());
        let mut records: Vec<_> = job
            .cursor
            .as_mut()
            .unwrap()
            .by_ref()
            .map(|r| r.unwrap())
            .collect();
        match mode {
            0 => {
                records.pop();
            }
            1 => {
                records.remove(0);
            }
            2 => {
                records.push(
                    cognivium_external_sort::SortRecord::new(
                        5_u64.to_be_bytes().to_vec(),
                        records[0].value().to_vec(),
                    )
                    .unwrap(),
                );
            }
            _ => {
                let values: Vec<_> = records.iter().map(|r| r.value().to_vec()).collect();
                for (i, r) in records.iter_mut().enumerate() {
                    *r = cognivium_external_sort::SortRecord::new(
                        r.key().to_vec(),
                        values[2 - i].clone(),
                    )
                    .unwrap();
                }
            }
        }
        replace_cursor(&db, &mut job, records);
        assert!(job.next_chunk(&db).is_err(), "mode {mode}");
        assert!(job.failed);
        assert!(job.cursor.is_none());
    }
}

#[derive(Debug)]
struct ChangesOnConfirmation {
    floor: PolicyFloor,
    reads: std::sync::atomic::AtomicUsize,
}
impl PolicyFloorProvider for ChangesOnConfirmation {
    fn current_floor(&self, _: &str, _: Instant) -> std::result::Result<PolicyFloor, FloorError> {
        let mut f = self.floor;
        f.valid_until = Instant::now() + Duration::from_secs(30);
        if self.reads.fetch_add(1, Ordering::AcqRel) > 0 {
            f.security.as_mut().unwrap().digest[0] ^= 1;
        }
        Ok(f)
    }
}
#[test]
fn full_preparation_checks_source_again_before_exposing_any_validated_prefix() {
    let (_root, db, floors) = fixture(3);
    let provider = Arc::new(ChangesOnConfirmation {
        floor: *floors.value.lock().unwrap(),
        reads: std::sync::atomic::AtomicUsize::new(0),
    });
    assert!(
        db.prepare_object_security_history(
            &db.trusted_host_security_history_maintenance(),
            &principal(),
            &authority(),
            provider.clone(),
            work()
        )
        .is_err()
    );
    assert_eq!(provider.reads.load(Ordering::Acquire), 2);
    assert!(
        fs::read_dir(db.config.data_dir.join("projection-scratch"))
            .unwrap()
            .next()
            .is_none()
    );
}

#[derive(Debug)]
struct LockCheckingProvider {
    database: Arc<Database>,
    floors: Arc<Floors>,
    reads: std::sync::atomic::AtomicUsize,
}
impl PolicyFloorProvider for LockCheckingProvider {
    fn current_floor(
        &self,
        tenant: &str,
        deadline: Instant,
    ) -> std::result::Result<PolicyFloor, FloorError> {
        // Provider calls must never inherit either database lock.
        drop(
            self.database
                .state
                .try_write()
                .expect("state lock crosses provider call"),
        );
        drop(
            self.database
                .commit_lock
                .try_lock()
                .expect("commit lock crosses provider call"),
        );
        self.reads.fetch_add(1, Ordering::AcqRel);
        self.floors.current_floor(tenant, deadline)
    }
}
#[test]
fn provider_calls_hold_no_native_locks_and_unrelated_native_commits_preserve_the_tenant_recipe() {
    let (_root, db, floors) = fixture(3);
    let db = Arc::new(db);
    let provider = Arc::new(LockCheckingProvider {
        database: db.clone(),
        floors: floors.clone(),
        reads: std::sync::atomic::AtomicUsize::new(0),
    });
    let mut job = prepare(&db, provider.clone());
    let business = serde_json::from_value(serde_json::json!({"id":"business","payload":{
        "kind":"resource","iri":"urn:business","scope":"test"}}))
    .unwrap();
    db.upsert_resource("tenant-b", "business", &business)
        .unwrap();
    let principal_b = ObjectPolicyPrincipal::bootstrap(
        "tenant-b",
        "admin",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap();
    let document = serde_json::json!({"format":"cognivium.object-policy.v1","tenant":"tenant-b","generation":1,
        "rules":[{"id":"manage","effect":"allow","actions":["security.policy.manage"],
            "selector":{"subjects":["admin"],"kinds":["security_policy"]},"fields":{"all":true,"names":[]}}]}).to_string();
    db.publish_object_policy(
        &principal_b,
        "other-tenant",
        &ObjectPolicyPublishRequest {
            document,
            expected_generation: None,
            deadline_ms: 30_000,
        },
    )
    .unwrap();
    let chunk = job.next_chunk(&db).unwrap().unwrap();
    confirm(&db, &floors, &chunk);
    job.acknowledge_published(&db, chunk).unwrap();
    assert!(job.is_complete());
    assert_eq!(provider.reads.load(Ordering::Acquire), 4);
}
