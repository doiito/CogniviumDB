use super::*;
use crate::engine::{retention_catalog_tests, test_config};
use crate::model::IntegrationOperation;
#[cfg(feature = "fault-injection")]
use cognivium_testkit::concurrency_gate::{ConcurrencyGate, ConcurrencyPermit};
#[cfg(feature = "fault-injection")]
use std::sync::OnceLock;
use std::time::Duration;

pub(crate) mod fixture;
mod write;

#[cfg(feature = "fault-injection")]
const INTENSIVE_IO_CAPACITY: usize = 2;
#[cfg(feature = "fault-injection")]
const INTENSIVE_IO_MAXIMUM_WAITERS: usize = 32;
#[cfg(feature = "fault-injection")]
const INTENSIVE_IO_MAXIMUM_WAIT: Duration = Duration::from_secs(600);
#[cfg(feature = "fault-injection")]
static INTENSIVE_IO_GATE: OnceLock<ConcurrencyGate> = OnceLock::new();

#[cfg(feature = "fault-injection")]
pub(crate) fn intensive_io_permit(test_name: &'static str) -> ConcurrencyPermit<'static> {
    let gate = INTENSIVE_IO_GATE.get_or_init(|| {
        ConcurrencyGate::new(INTENSIVE_IO_CAPACITY, INTENSIVE_IO_MAXIMUM_WAITERS)
            .expect("fixed Retention intensive I/O gate bounds are valid")
    });
    let permit = gate
        .acquire(INTENSIVE_IO_MAXIMUM_WAIT)
        .unwrap_or_else(|error| panic!("Retention intensive I/O admission failed: {error}"));
    let admission = permit.admission();
    eprintln!(
        "RETENTION_INTENSIVE_IO_ADMISSION test={test_name} ticket={} contended={} capacity={} active={} waiting={} peak_active={} peak_waiting={}",
        admission.ticket,
        admission.contended,
        admission.snapshot.capacity,
        admission.snapshot.active,
        admission.snapshot.waiting,
        admission.snapshot.peak_active,
        admission.snapshot.peak_waiting
    );
    permit
}

pub(crate) fn fixture(count: u64) -> (tempfile::TempDir, Arc<Database>) {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = Arc::new(Database::open(test_config::bounded_database_fixture(root.path())).unwrap());
    db.ingest("tenant-a", "seed", crate::engine::tests::input())
        .unwrap();
    for generation in 1..=count {
        retention_catalog_tests::commit(
            &db,
            &format!("register-{generation}"),
            IntegrationOperation::RegisterRetentionGeneration {
                generation: retention_catalog_tests::building(generation, 1),
            },
        );
    }
    (root, db)
}

pub(crate) fn fail(db: &Database, generation: u64) {
    retention_catalog_tests::commit(
        db,
        &format!("fail-{generation}"),
        IntegrationOperation::FailRetentionGeneration {
            generation,
            failure_code: "BUILD_FAILED".into(),
        },
    );
}

pub(crate) fn unrelated(db: &Database) {
    db.ingest("tenant-b", "unrelated", crate::engine::tests::input())
        .unwrap();
}

pub(crate) fn memory(db: &Database) -> cognivium_common::SharedMemoryBudget {
    db.retention_read_memory.clone()
}

pub(crate) fn io_snapshot(db: &Database) -> cognivium_resource_governor::DeviceIoSnapshot {
    db.resource_governor.device_io().snapshot().unwrap()
}

pub(crate) fn io_governor(db: &Database) -> cognivium_resource_governor::DeviceIoGovernor {
    db.resource_governor.device_io().clone()
}

pub(crate) fn reopen(path: &std::path::Path) -> Arc<Database> {
    Arc::new(Database::open(test_config::bounded_database_fixture(path)).unwrap())
}

pub(crate) fn reopen_readonly(path: &std::path::Path) -> Arc<Database> {
    let mut config = test_config::bounded_database_fixture(path);
    config.access_mode = crate::engine::DatabaseAccessMode::ReadOnlyReplica;
    Arc::new(Database::open(config).unwrap())
}

fn scope() -> RetentionReadScope {
    RetentionReadScope::new("operator-a", 1, [1; 32]).unwrap()
}
fn work(count: usize) -> ResourceBudget {
    ResourceBudget::new(count, 0, Deadline::unbounded())
}

#[test]
fn public_page_is_bounded_scoped_and_parent_owned() {
    let (_root, db) = fixture(3);
    let request = RetentionGenerationsRequest {
        limit: 1,
        ..Default::default()
    };
    let mut budget = work(3);
    let page = db
        .retention_generations("system", &scope(), &request, &mut budget)
        .unwrap();
    assert_eq!(page.view().rows[0].generation, 1);
    assert_eq!(budget.remaining_candidates(), 2);
    let used = db.retention_read_memory.usage().used;
    assert!(used > 0);
    let token = serde_json::to_string(&page.view().continuation.unwrap()).unwrap();
    let bytes = db
        .encode_retention_read(&page, request.maximum_output_bytes, Deadline::unbounded())
        .unwrap();
    assert!(db.retention_read_memory.usage().used > used);
    drop(page);
    let clone = bytes.clone();
    drop(bytes);
    assert!(db.retention_read_memory.usage().used > 0);
    drop(clone);
    assert_eq!(db.retention_read_memory.usage().used, 0);
    let next = RetentionGenerationsRequest {
        continuation: Some(token),
        ..request
    };
    let page = db
        .retention_generations("system", &scope(), &next, &mut budget)
        .unwrap();
    assert_eq!(page.view().rows[0].generation, 2);
    assert_eq!(budget.remaining_candidates(), 1);
    drop(page);
    assert_eq!(db.retention_read_memory.usage().used, 0);
}

#[test]
fn non_system_scope_and_expiration_precede_untrusted_parse() {
    let (_root, db) = fixture(1);
    let request = RetentionGenerationsRequest {
        continuation: Some("not-json".into()),
        ..Default::default()
    };
    assert!(matches!(
        db.retention_generations("tenant-a", &scope(), &request, &mut work(1)),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        db.retention_generation("tenant-a", 0, Deadline::unbounded()),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        db.retention_health("tenant-a", Deadline::unbounded()),
        Err(Error::Forbidden)
    ));
    let mut expired = ResourceBudget::new(1, 0, Deadline::after(Duration::ZERO));
    assert!(matches!(
        db.retention_generations("system", &scope(), &request, &mut expired),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(db.retention_read_memory.usage().used, 0);
    assert!(RetentionReadScope::new("", 1, [0; 32]).is_err());
    assert!(RetentionReadScope::new("x", 0, [0; 32]).is_err());
}

#[test]
fn wrong_principal_policy_context_and_catalog_revision_never_restart_cursor() {
    let (_root, db) = fixture(2);
    let page = db
        .retention_generations(
            "system",
            &scope(),
            &RetentionGenerationsRequest {
                limit: 1,
                ..Default::default()
            },
            &mut work(1),
        )
        .unwrap();
    let token = serde_json::to_string(&page.view().continuation.unwrap()).unwrap();
    drop(page);
    let request = RetentionGenerationsRequest {
        continuation: Some(token),
        ..Default::default()
    };
    for other in [
        RetentionReadScope::new("operator-b", 1, [1; 32]).unwrap(),
        RetentionReadScope::new("operator-a", 2, [1; 32]).unwrap(),
        RetentionReadScope::new("operator-a", 1, [2; 32]).unwrap(),
    ] {
        assert!(
            matches!(db.retention_generations("system", &other, &request, &mut work(2)),
            Err(Error::CodedConflict { ref code, .. }) if code == "RETENTION_CATALOG_CURSOR")
        );
    }
    fail(&db, 2);
    assert!(matches!(
        db.retention_generations("system", &scope(), &request, &mut work(2)),
        Err(Error::CodedConflict { .. })
    ));
    assert_eq!(db.retention_read_memory.usage().used, 0);
}

#[test]
fn insufficient_work_and_shared_memory_refuse_without_fee_leak() {
    let (_root, db) = fixture(2);
    assert!(
        db.retention_generations("system", &scope(), &Default::default(), &mut work(0))
            .is_err()
    );
    assert_eq!(db.retention_read_memory.usage().used, 0);
    let busy = db
        .retention_read_memory
        .reserve(db.retention_read_memory.usage().limit)
        .unwrap();
    assert!(
        matches!(db.retention_generations("system", &scope(), &Default::default(), &mut work(2)),
        Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_READ_MEMORY")
    );
    drop(busy);
    drop(
        db.retention_generations("system", &scope(), &Default::default(), &mut work(2))
            .unwrap(),
    );
    assert_eq!(db.retention_read_memory.usage().used, 0);
}

#[test]
fn compact_health_get_and_busy_state_do_not_mutate_or_scan() {
    let (_root, db) = fixture(1);
    let before = db.retention_read_catalog().unwrap().read_status().unwrap();
    let io_before = db.resource_governor.device_io().snapshot().unwrap();
    let metadata = db
        .retention_generation("system", 1, Deadline::unbounded())
        .unwrap();
    assert_eq!(metadata.generation, 1);
    assert!(matches!(
        db.retention_generation("system", 2, Deadline::unbounded()),
        Err(Error::NotFound)
    ));
    let health = db
        .retention_health("system", Deadline::unbounded())
        .unwrap();
    assert_eq!(health.total_generations, 1);
    assert_eq!(health.building, 1);
    assert_eq!(
        health.runtime_phase,
        crate::RetentionReadRuntimePhase::Unavailable
    );
    assert_eq!(health.runtime_generation, None);
    assert_eq!(
        db.retention_read_catalog().unwrap().read_status().unwrap(),
        before
    );
    assert_eq!(db.retention_read_memory.usage().used, 0);
    assert_eq!(
        db.resource_governor.device_io().snapshot().unwrap(),
        io_before
    );
    let guard = db.state.write().unwrap();
    assert!(
        matches!(db.retention_health("system", Deadline::unbounded()),
        Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_READ_BUSY")
    );
    assert!(matches!(
        db.retention_generation("system", 1, Deadline::unbounded()),
        Err(Error::Backpressure { .. })
    ));
    drop(guard);
}
