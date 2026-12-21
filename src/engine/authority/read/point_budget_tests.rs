//! Actual LocalStorage point/closure admission, before recursive decoding.
use super::*;
use cognivium_storage_api::{SnapshotBatchVisitor, SnapshotRow};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct Probe {
    calls: AtomicUsize,
    materialized: AtomicUsize,
    limits: Mutex<Vec<usize>>,
}

struct ObservedReader {
    inner: Box<dyn SnapshotReader>,
    probe: Arc<Probe>,
}

impl SnapshotReader for ObservedReader {
    fn get_row(&self, _id: &ResourceId) -> cognivium_common::Result<Option<SnapshotRow>> {
        panic!("bounded authority point called an ordinary provider point")
    }

    fn get_row_with_payload_limit(
        &self,
        id: &ResourceId,
        limit: usize,
        options: PointBatchOptions,
    ) -> cognivium_common::Result<Option<SnapshotRow>> {
        self.probe.calls.fetch_add(1, Ordering::SeqCst);
        self.probe.limits.lock().unwrap().push(limit);
        let row = self.inner.get_row_with_payload_limit(id, limit, options)?;
        if let Some(row) = &row {
            self.probe
                .materialized
                .fetch_add(row.payload.len(), Ordering::SeqCst);
        }
        Ok(row)
    }

    fn scan_type_batches(
        &self,
        type_url: &str,
        batch_rows: usize,
        visitor: &mut SnapshotBatchVisitor<'_>,
    ) -> cognivium_common::Result<()> {
        self.inner.scan_type_batches(type_url, batch_rows, visitor)
    }
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    Resource,
    Memory,
}

impl Kind {
    const ALL: [Self; 2] = [Self::Resource, Self::Memory];

    fn id(self) -> &'static str {
        match self {
            Self::Resource => "resource-point",
            Self::Memory => "memory-point",
        }
    }

    fn lengths(self, snapshot: &LocalAuthoritySnapshot) -> (usize, usize) {
        fn actual<T: AuthorityObject>(
            snapshot: &LocalAuthoritySnapshot,
            id: &str,
        ) -> (usize, usize) {
            let row = snapshot
                .objects
                .get_row(&object_key::<T>("tenant-a", id))
                .unwrap()
                .unwrap();
            let value = snapshot
                .decode_requested::<T>(&row, "tenant-a", id)
                .unwrap();
            let closure = snapshot.closures.as_ref().map_or(0, |reader| {
                reader
                    .get_row(&closure_key(&value))
                    .unwrap()
                    .map_or(0, |row| row.payload.len())
            });
            (row.payload.len(), closure)
        }
        match self {
            Self::Resource => actual::<ResourceObject>(snapshot, self.id()),
            Self::Memory => actual::<MemoryRecord>(snapshot, self.id()),
        }
    }

    fn read(
        self,
        snapshot: &LocalAuthoritySnapshot,
        work: &mut ResourceBudget,
        memory: &SharedMemoryBudget,
    ) -> Result<(u64, Option<u64>, cognivium_common::MemoryReservation)> {
        match self {
            Self::Resource => {
                let (value, owner) =
                    snapshot.resource_bounded("tenant-a", self.id(), 1024 * 1024, work, memory)?;
                let version = (value.system_from, value.system_to);
                drop(value);
                Ok((version.0, version.1, owner))
            }
            Self::Memory => {
                let (value, owner) =
                    snapshot.memory_bounded("tenant-a", self.id(), 1024 * 1024, work, memory)?;
                let version = (value.system_from, value.system_to);
                drop(value);
                Ok((version.0, version.1, owner))
            }
        }
    }
}

fn seed(db: &Database, version: u64) {
    let resource = serde_json::from_value(serde_json::json!({
        "id": "resource-point", "expected_version": (version > 1).then_some(version - 1),
        "payload": {"kind": "resource", "iri": format!("urn:point:{version}"), "scope": "test"}
    }))
    .unwrap();
    db.upsert_resource("tenant-a", &format!("resource-{version}"), &resource)
        .unwrap();
    db.upsert_memory(
        "tenant-a",
        &format!("memory-{version}"),
        &MemoryWriteRequest {
            id: Some("memory-point".into()),
            kind: MemoryKind::Episodic,
            agent_id: "agent-a".into(),
            content: serde_json::json!({"version": version}),
            text: format!("point memory version {version}"),
            source_digest: Some("sha256:12345678".into()),
            provenance_ids: Vec::new(),
            event_time: Some(100),
            expires_at: None,
            expected_version: (version > 1).then_some(version - 1),
        },
    )
    .unwrap();
}

fn snapshot(db: &Database, requested: u64) -> LocalAuthoritySnapshot {
    LocalAuthoritySnapshot::capture(&db.storage, db.state.read().unwrap().commit_seq, requested)
        .unwrap()
}

fn observe(snapshot: LocalAuthoritySnapshot) -> (LocalAuthoritySnapshot, Arc<Probe>, Arc<Probe>) {
    let points = Arc::new(Probe::default());
    let closures_probe = Arc::new(Probe::default());
    let LocalAuthoritySnapshot {
        requested,
        observed_head,
        objects,
        closures,
    } = snapshot;
    (
        LocalAuthoritySnapshot {
            requested,
            observed_head,
            objects: Box::new(ObservedReader {
                inner: objects,
                probe: points.clone(),
            }),
            closures: closures.map(|inner| {
                Box::new(ObservedReader {
                    inner,
                    probe: closures_probe.clone(),
                }) as Box<dyn SnapshotReader>
            }),
        },
        points,
        closures_probe,
    )
}

#[test]
fn batch_key_reuse_still_checks_physical_and_logical_identity_and_version() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    seed(&db, 1);
    let reader = snapshot(&db, 2);
    let id = Kind::Resource.id();
    let key = object_key::<ResourceObject>("tenant-a", id);
    let mut row = reader.objects.get_row(&key).unwrap().unwrap();
    let decode = |r: &SnapshotRow, tenant: &str, id: &str| {
        reader.decode_keyed::<ResourceObject>(
            r,
            tenant,
            id,
            &object_key::<ResourceObject>(tenant, id),
        )
    };
    assert_eq!(decode(&row, "tenant-a", id).unwrap().id, id);
    row.resource_id = object_key::<ResourceObject>("tenant-b", id);
    assert!(decode(&row, "tenant-a", id).is_err());
    assert!(decode(&row, "tenant-b", id).is_err());
    row.resource_id = object_key::<ResourceObject>("tenant-a", "other");
    assert!(decode(&row, "tenant-a", "other").is_err());
    row.resource_id = key;
    row.commit_seq = CommitSeq(2);
    assert!(decode(&row, "tenant-a", id).is_err());
}

#[test]
fn current_resource_and_memory_zero_io_do_not_enter_real_provider() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    seed(&db, 1);
    for kind in Kind::ALL {
        let (snapshot, point, _) = observe(snapshot(&db, 2));
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let mut work = ResourceBudget::new(1, 0, Deadline::unbounded());
        assert!(
            matches!(kind.read(&snapshot, &mut work, &memory), Err(Error::Backpressure { ref code, .. }) if code == "BUDGET_EXCEEDED")
        );
        assert_eq!(point.calls.load(Ordering::SeqCst), 0, "{kind:?}");
        assert_eq!(point.materialized.load(Ordering::SeqCst), 0);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn current_points_reject_one_byte_short_before_raw_materialization_and_retry_exactly() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    seed(&db, 1);
    for kind in Kind::ALL {
        let original = snapshot(&db, 2);
        let (bytes, closure) = kind.lengths(&original);
        assert_eq!(closure, 0);
        let (snapshot, point, _) = observe(original);
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let deadline = Deadline::after(Duration::from_secs(30));
        let mut short = ResourceBudget::new(1, (bytes - 1) as u64, deadline);
        assert!(
            matches!(kind.read(&snapshot, &mut short, &memory), Err(Error::Backpressure { ref code, .. }) if code == "BUDGET_EXCEEDED")
        );
        assert_eq!(point.materialized.load(Ordering::SeqCst), 0, "{kind:?}");
        assert_eq!(memory.usage().used, 0);
        let mut exact = ResourceBudget::new(1, bytes as u64, deadline);
        let result = kind.read(&snapshot, &mut exact, &memory).unwrap();
        assert!(result.1.is_none());
        assert!(memory.usage().used > 0);
        assert_eq!(exact.remaining_io_bytes(), 0);
        assert_eq!(*point.limits.lock().unwrap(), [bytes - 1, bytes]);
        drop(result);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn historical_closures_share_remaining_io_and_never_materialize_an_over_budget_row() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    seed(&db, 1);
    seed(&db, 2);
    for kind in Kind::ALL {
        let original = snapshot(&db, 2);
        let (bytes, closure_bytes) = kind.lengths(&original);
        assert!(closure_bytes > 0);
        let (snapshot, point, closure) = observe(original);
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let deadline = Deadline::after(Duration::from_secs(30));
        let mut short = ResourceBudget::new(2, (bytes + closure_bytes - 1) as u64, deadline);
        assert!(
            matches!(kind.read(&snapshot, &mut short, &memory), Err(Error::Backpressure { ref code, .. }) if code == "BUDGET_EXCEEDED")
        );
        assert_eq!(point.materialized.load(Ordering::SeqCst), bytes);
        assert_eq!(closure.materialized.load(Ordering::SeqCst), 0, "{kind:?}");
        assert_eq!(memory.usage().used, 0);
        let mut exact = ResourceBudget::new(2, (bytes + closure_bytes) as u64, deadline);
        let result = kind.read(&snapshot, &mut exact, &memory).unwrap();
        assert!(result.1.is_some());
        assert_eq!(exact.remaining_io_bytes(), 0);
        assert_eq!(exact.remaining_candidates(), 0);
        assert_eq!(
            *closure.limits.lock().unwrap(),
            [closure_bytes - 1, closure_bytes]
        );
        drop(result);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn historical_closure_with_zero_remaining_io_is_refused_before_second_provider_call() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    seed(&db, 1);
    seed(&db, 2);
    for kind in Kind::ALL {
        let original = snapshot(&db, 2);
        let (bytes, _) = kind.lengths(&original);
        let (snapshot, point, closure) = observe(original);
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let mut work = ResourceBudget::new(2, bytes as u64, Deadline::unbounded());
        assert!(
            matches!(kind.read(&snapshot, &mut work, &memory), Err(Error::Backpressure { ref code, .. }) if code == "BUDGET_EXCEEDED")
        );
        assert_eq!(point.calls.load(Ordering::SeqCst), 1);
        assert_eq!(closure.calls.load(Ordering::SeqCst), 0, "{kind:?}");
        assert_eq!(memory.usage().used, 0);
    }
}
