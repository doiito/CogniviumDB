use super::*;
use cognivium_policy_floor::{FloorError, SecurityStateFloor};
use std::sync::Mutex;
mod controls;
#[cfg(feature = "fault-injection")]
mod faults;

#[derive(Debug)]
struct Floors {
    value: Mutex<PolicyFloor>,
    available: AtomicBool,
}
impl PolicyFloorProvider for Floors {
    fn current_floor(
        &self,
        _tenant: &str,
        deadline: Instant,
    ) -> std::result::Result<PolicyFloor, FloorError> {
        if Instant::now() >= deadline {
            return Err(FloorError::DeadlineExceeded);
        }
        if !self.available.load(Ordering::Acquire) {
            return Err(FloorError::Unavailable);
        }
        let mut floor = *self.value.lock().unwrap();
        floor.valid_until = Instant::now() + Duration::from_secs(30);
        Ok(floor)
    }
}
fn principal() -> ObjectPolicyPrincipal {
    ObjectPolicyPrincipal::bootstrap(
        "tenant-a",
        "admin",
        7,
        [0x51; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap()
}
fn authority() -> ObjectSecurityAnchorAuthority {
    ObjectSecurityAnchorAuthority::trusted_host("control-a").unwrap()
}
fn publish(db: &Database, generation: u64) {
    let document=serde_json::json!({"format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":generation,
        "rules":[{"id":"manage","effect":"allow","actions":["security.policy.manage"],"selector":{"subjects":["admin"],"kinds":["security_policy"]},"fields":{"all":true,"names":[]}}]}).to_string();
    db.publish_object_policy(
        &principal(),
        &format!("p{generation}"),
        &ObjectPolicyPublishRequest {
            document,
            expected_generation: (generation > 1).then_some(generation - 1),
            deadline_ms: 30_000,
        },
    )
    .unwrap();
}
fn floor(db: &Database) -> PolicyFloor {
    let p = db.current_object_policy(&principal(), 30_000).unwrap();
    let s = p.security_state(db).unwrap();
    PolicyFloor {
        catalog_generation: 1,
        catalog_digest: [1; 32],
        policy_generation: p.generation(),
        policy_digest: p.digest(),
        security: Some(SecurityStateFloor {
            generation: s.generation(),
            digest: s.digest(),
        }),
        invalidation_epoch: 0,
        valid_until: Instant::now() + Duration::from_secs(30),
    }
}
fn fixture(gap: u64) -> (tempfile::TempDir, Database, Arc<Floors>) {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(
        &root.path().join("db"),
    ))
    .unwrap();
    let floor = populate(&db, gap);
    (
        root,
        db,
        Arc::new(Floors {
            value: Mutex::new(floor),
            available: AtomicBool::new(true),
        }),
    )
}
fn populate(db: &Database, gap: u64) -> PolicyFloor {
    publish(db, 1);
    let first = floor(db);
    db.bind_object_security_anchor(&principal(), &authority(), "bind", 30_000)
        .unwrap();
    for generation in 2..=gap {
        publish(db, generation);
        if generation % 24 == 0 {
            db.checkpoint().unwrap();
        }
    }
    if gap == 0 { floor(db) } else { first }
}

fn work() -> ResourceBudget {
    ResourceBudget::new(
        65_536,
        256 * 1024 * 1024,
        Deadline::after(Duration::from_secs(120)),
    )
}
fn prepare(db: &Database, provider: Arc<dyn PolicyFloorProvider>) -> PreparedObjectSecurityHistory {
    db.prepare_object_security_history(
        &db.trusted_host_security_history_maintenance(),
        &principal(),
        &authority(),
        provider,
        work(),
    )
    .unwrap()
}
fn confirm(db: &Database, floors: &Floors, chunk: &ObjectSecurityHistoryChunk) {
    let target = chunk.proof(db).unwrap().target();
    let mut f = floors.value.lock().unwrap();
    f.catalog_generation += 1;
    f.catalog_digest = *blake3::hash(&f.catalog_generation.to_le_bytes()).as_bytes();
    f.policy_generation = chunk.policy_generation();
    f.policy_digest = chunk.policy_digest();
    f.security = Some(SecurityStateFloor {
        generation: target.generation,
        digest: target.digest,
    });
}
fn write_floor(path: &Path, value: PolicyFloor) {
    let security = value.security.unwrap();
    std::fs::write(path,serde_json::json!({"schema_version":2,"authority":"control-a","catalog_generation":value.catalog_generation,
        "floors":[{"tenant":"tenant-a","policy_generation":value.policy_generation,
            "policy_digest":blake3::Hash::from_bytes(value.policy_digest).to_hex().to_string(),
            "security_generation":security.generation,"security_digest":blake3::Hash::from_bytes(security.digest).to_hex().to_string()}]}).to_string()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

#[test]
fn authenticated_spool_codec_has_an_independent_hash_oracle_and_rejects_crc_correct_changes() {
    let tenant = "tenant-a";
    let start = advance_security_chain(
        None,
        tenant,
        SecurityChainStep {
            commit_seq: 1,
            policy_digest: [1; 32],
            labels_root: [2; 32],
            record_fingerprint: [3; 32],
        },
    )
    .unwrap();
    let step = SecurityChainStep {
        commit_seq: 3,
        policy_digest: [4; 32],
        labels_root: [2; 32],
        record_fingerprint: [5; 32],
    };
    let current = advance_security_chain(Some(start), tenant, step).unwrap();
    let end = codec::terminal(tenant, current);
    let (record, hash) = codec::encode(
        tenant,
        codec::Row {
            current,
            step,
            policy_generation: 8,
            next: end,
        },
    )
    .unwrap();
    assert_eq!(record.value().len(), 276);
    assert_eq!(record.key(), 2_u64.to_be_bytes());
    let mut input = b"cognivium.security-spool.row.v1\0".to_vec();
    input.extend_from_slice(&8_u64.to_le_bytes());
    input.extend_from_slice(b"tenant-a");
    input.extend_from_slice(&record.value()[..272]);
    assert_eq!(hash, *blake3::hash(&input).as_bytes());
    assert_eq!(
        codec::decode(tenant, &record, hash, start).unwrap().next,
        end
    );
    for index in 0..276 {
        let mut value = record.value().to_vec();
        value[index] ^= 1;
        if index < 272 {
            let crc = cognivium_common::checksum::hash(&value[..272]);
            value[272..].copy_from_slice(&crc.to_le_bytes());
        }
        let bad = cognivium_external_sort::SortRecord::new(record.key().to_vec(), value).unwrap();
        assert!(
            codec::decode(tenant, &bad, hash, start).is_err(),
            "byte {index}"
        );
    }
    assert!(codec::decode("tenant-b", &record, hash, start).is_err());
    let bad = cognivium_external_sort::SortRecord::new(
        3_u64.to_be_bytes().to_vec(),
        record.value().to_vec(),
    )
    .unwrap();
    assert!(codec::decode(tenant, &bad, hash, start).is_err());
    assert!(shape(u64::MAX).is_err());
}

#[test]
fn actual_long_native_history_is_consumed_in_256_step_chunks_with_fresh_file_confirmation() {
    let (root, db, floors) = fixture(513);
    let path = root.path().join("floor.json");
    write_floor(&path, *floors.value.lock().unwrap());
    let provider = db
        .private_file_object_policy_floors(&path, "control-a", Duration::from_secs(30), 30_000)
        .unwrap();
    assert!(
        matches!(db.prepare_object_security_succession(&principal(),&authority(),provider.clone(),&mut work(),30_000),
        Err(Error::CodedConflict {code,..}) if code=="OBJECT_SECURITY_HISTORY_MAINTENANCE_REQUIRED")
    );
    let before = db
        .projection_migration
        .as_ref()
        .unwrap()
        .memory()
        .usage()
        .used;
    let mut job = prepare(&db, provider.clone());
    assert_eq!((job.stats().successors, job.stats().chunks), (513, 3));
    let mut lengths = vec![];
    let mut previous = floors.value.lock().unwrap().security.unwrap().digest;
    while let Some(chunk) = job.next_chunk(&db).unwrap() {
        let proof = chunk.proof(&db).unwrap();
        assert_eq!(proof.base().unwrap().digest, previous);
        lengths.push(proof.steps().len());
        previous = proof.target().digest;
        confirm(&db, &floors, &chunk);
        write_floor(&path, *floors.value.lock().unwrap());
        provider
            .refresh(Instant::now() + Duration::from_secs(30))
            .unwrap();
        job.acknowledge_published(&db, chunk).unwrap();
    }
    assert_eq!(lengths, [256, 256, 1]);
    assert!(job.is_complete());
    assert_eq!(
        db.projection_migration
            .as_ref()
            .unwrap()
            .memory()
            .usage()
            .used,
        before
    );
    db.current_active_object_security(&principal(), provider, 30_000)
        .unwrap();
    assert!(
        fs::read_dir(db.config.data_dir.join("projection-scratch"))
            .unwrap()
            .next()
            .is_none()
    );
}

#[test]
fn zero_gap_confirms_once_and_ack_requires_actual_source_progress() {
    let (_root, db, floors) = fixture(0);
    let mut job = prepare(&db, floors.clone());
    let chunk = job.next_chunk(&db).unwrap().unwrap();
    assert!(chunk.proof(&db).unwrap().steps().is_empty());
    assert!(chunk.is_last());
    job.acknowledge_published(&db, chunk).unwrap();
    assert!(job.next_chunk(&db).unwrap().is_none());
    let (_root, db, floors) = fixture(3);
    let mut job = prepare(&db, floors.clone());
    let chunk = job.next_chunk(&db).unwrap().unwrap();
    assert!(job.acknowledge_published(&db, chunk).is_err());
    assert!(job.next_chunk(&db).is_err());
}

#[test]
fn pending_misuse_recipe_drop_and_source_recovery_do_not_revive_outstanding_chunks() {
    let (_root, db, floors) = fixture(3);
    let mut job = prepare(&db, floors.clone());
    let chunk = job.next_chunk(&db).unwrap().unwrap();
    assert!(job.next_chunk(&db).is_err());
    assert!(chunk.proof(&db).is_err());
    let mut job = prepare(&db, floors.clone());
    let chunk = job.next_chunk(&db).unwrap().unwrap();
    drop(job);
    assert!(chunk.proof(&db).is_err());
    let mut job = prepare(&db, floors.clone());
    floors.available.store(false, Ordering::Release);
    assert!(job.next_chunk(&db).is_err());
    floors.available.store(true, Ordering::Release);
    assert!(job.next_chunk(&db).is_err());
    let mut job = prepare(&db, floors.clone());
    floors.value.lock().unwrap().invalidation_epoch += 1;
    assert!(job.next_chunk(&db).is_err());
}

#[test]
fn valid_transport_checksums_cannot_replace_the_spool_commitment_or_reset_its_cursor() {
    let (_root, db, floors) = fixture(1);
    let mut job = prepare(&db, floors);
    let record = job.cursor.as_mut().unwrap().next().unwrap().unwrap();
    drop(job.cursor.take());
    let mut value = record.value().to_vec();
    value[232] ^= 1;
    let crc = cognivium_common::checksum::hash(&value[..272]);
    value[272..].copy_from_slice(&crc.to_le_bytes());
    let forged = cognivium_external_sort::SortRecord::new(record.key().to_vec(), value).unwrap();
    let runtime = db.projection_migration.as_ref().unwrap();
    let plan = SortPlan::build(shape(1).unwrap(), runtime.config().sort_policy).unwrap();
    let admission = ExternalSortAdmissionPlan::build(plan, Some(runtime.page_codecs())).unwrap();
    let mut sorter = ExternalSorter::create_with_runtime(
        runtime.scratch(),
        admission,
        runtime.page_codecs(),
        runtime.memory(),
        runtime.config().scratch_emergency_reserve_bytes,
    )
    .unwrap()
    .with_deadline(job.work.deadline())
    .unwrap();
    job.telemetry = sorter.io_telemetry();
    sorter.push(forged).unwrap();
    job.cursor = Some(
        sorter
            .finish()
            .unwrap()
            .into_iter(job.work.deadline())
            .unwrap(),
    );
    assert!(job.next_chunk(&db).is_err());
    assert!(job.failed);
    assert!(job.cursor.is_none());
    assert!(job.next_chunk(&db).is_err());
}

#[test]
fn host_budget_authority_instance_source_fork_and_native_currentness_are_fenced() {
    let (_root, db, floors) = fixture(3);
    let maintenance = db.trusted_host_security_history_maintenance();
    for budget in [
        ResourceBudget::new(
            0,
            256 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
        ),
        ResourceBudget::new(65_536, 1, Deadline::after(Duration::from_secs(30))),
        ResourceBudget::new(65_536, 256 * 1024 * 1024, Deadline::after(Duration::ZERO)),
    ] {
        assert!(
            db.prepare_object_security_history(
                &maintenance,
                &principal(),
                &authority(),
                floors.clone(),
                budget
            )
            .is_err()
        );
    }
    let mut job = prepare(&db, floors.clone());
    let (_other, other, _) = fixture(3);
    assert!(job.next_chunk(&other).is_err());
    assert!(
        other
            .prepare_object_security_history(
                &maintenance,
                &principal(),
                &authority(),
                floors.clone(),
                work()
            )
            .is_err()
    );
    let mut job = prepare(&db, floors.clone());
    publish(&db, 4);
    assert!(job.next_chunk(&db).is_err());
    let mut changed = *floors.value.lock().unwrap();
    changed.security.as_mut().unwrap().digest[0] ^= 1;
    *floors.value.lock().unwrap() = changed;
    assert!(
        db.prepare_object_security_history(
            &maintenance,
            &principal(),
            &authority(),
            floors,
            work()
        )
        .is_err()
    );
}
