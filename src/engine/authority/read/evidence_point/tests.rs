use super::*;
use cognivium_storage_api::{SnapshotBatchVisitor, SnapshotRow};
use std::sync::Mutex;

struct Legacy;
impl AuthorityReadSnapshot for Legacy {
    fn visit_current_resources(
        &self,
        _: Deadline,
        _: &mut AuthorityResourceVisitor<'_>,
    ) -> Result<()> {
        unreachable!()
    }
    fn visit_current_claims(&self, _: Deadline, _: &mut AuthorityClaimVisitor<'_>) -> Result<()> {
        unreachable!()
    }
    fn projection_source(&self) -> Result<ProjectionSourceDigest> {
        unreachable!()
    }
    fn observation(&self, _: &str, _: &str) -> Result<Observation> {
        unreachable!()
    }
    fn evidence(&self, _: &str, _: &str) -> Result<Evidence> {
        panic!("an unsupported provider must not use its legacy point")
    }
    fn claim(&self, _: &str, _: &str) -> Result<Claim> {
        unreachable!()
    }
    fn resource(&self, _: &str, _: &str) -> Result<ResourceObject> {
        unreachable!()
    }
    fn resource_version(&self, _: &str, _: &str) -> Result<ResourceObject> {
        unreachable!()
    }
    fn resources(
        &self,
        _: &str,
        _: usize,
        _: &mut dyn FnMut(&ResourceObject) -> bool,
    ) -> Result<Vec<ResourceObject>> {
        unreachable!()
    }
    fn claims(&self, _: &str, _: TimestampMillis, _: usize) -> Result<Vec<Claim>> {
        unreachable!()
    }
}

#[test]
fn unsupported_provider_refuses_without_fallback_or_spending_original_allowance() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let mut work = ResourceBudget::new(1, 100, Deadline::unbounded());
    assert!(matches!(
        EvidencePointRead {
            memory: &memory,
            maximum_payload_bytes: 100,
            deadline: None,
            work: &mut work
        }
        .require(&Legacy, "tenant-a", "evidence-a", &mut |_| panic!(
            "unsupported"
        )),
        Err(Error::Conflict(_))
    ));
    assert_eq!(
        (work.remaining_candidates(), work.remaining_io_bytes()),
        (1, 100)
    );
    assert_eq!(memory.usage().peak, 0);
}
use std::sync::atomic::{AtomicUsize, Ordering};

struct Reader {
    row: Option<SnapshotRow>,
    memory: SharedMemoryBudget,
    calls: Arc<AtomicUsize>,
    deadline: Arc<Mutex<Option<Deadline>>>,
    broken: bool,
}
impl SnapshotReader for Reader {
    fn get_row(&self, _: &ResourceId) -> cognivium_common::Result<Option<SnapshotRow>> {
        panic!("bounded maintenance must not fall back to ordinary points")
    }
    fn get_row_with_payload_limit(
        &self,
        _: &ResourceId,
        limit: usize,
        options: PointBatchOptions,
    ) -> cognivium_common::Result<Option<SnapshotRow>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.deadline.lock().unwrap() = options.deadline;
        assert!(self.memory.usage().used >= RAW_FACTOR * limit + RAW_FIXED);
        if self.row.as_ref().is_some_and(|r| r.payload.len() > limit) && !self.broken {
            return Err(cognivium_common::StableError::new(
                "STORAGE_LIMIT",
                "bounded fixture",
            ));
        }
        Ok(self.row.clone())
    }
    fn scan_type_batches(
        &self,
        _: &str,
        _: usize,
        _: &mut SnapshotBatchVisitor<'_>,
    ) -> cognivium_common::Result<()> {
        panic!("point must not scan")
    }
}
fn evidence() -> Evidence {
    Evidence {
        id: "evidence-a".into(),
        tenant_id: "tenant-a".into(),
        artifact_uri: "urn:文".into(),
        content_hash: "hash".into(),
        locator: "位置".repeat(32),
        trust: 0.9,
        commit_seq: 5,
        artifact_ref: Some(ArtifactEvidenceRef {
            artifact_id: "artifact-a".into(),
            artifact_version: 1,
            artifact_system_from: 1,
        }),
    }
}
fn row() -> SnapshotRow {
    let mutation = object_mutation(&evidence()).unwrap();
    SnapshotRow {
        resource_id: mutation.resource_id,
        type_url: mutation.type_url,
        schema_version: 1,
        commit_seq: CommitSeq(5),
        payload: mutation.payload,
    }
}
fn snapshot(
    memory: &SharedMemoryBudget,
    row: Option<SnapshotRow>,
    broken: bool,
) -> (
    LocalAuthoritySnapshot,
    Arc<AtomicUsize>,
    Arc<Mutex<Option<Deadline>>>,
) {
    let calls = Arc::new(AtomicUsize::new(0));
    let deadline = Arc::new(Mutex::new(None));
    (
        LocalAuthoritySnapshot {
            requested: 5,
            observed_head: 7,
            objects: Box::new(Reader {
                row,
                memory: memory.clone(),
                calls: calls.clone(),
                deadline: deadline.clone(),
                broken,
            }),
            closures: None,
        },
        calls,
        deadline,
    )
}

#[test]
fn exact_parent_is_paid_before_provider_and_decoder_and_one_short_refuses() {
    let n = row().payload.len();
    let fee = (RAW_FACTOR + RETRIEVAL_DECODER_FACTOR) * n + RAW_FIXED + RETRIEVAL_DECODER_FIXED;
    for short in [false, true] {
        let parent = SharedMemoryBudget::new(fee - usize::from(short));
        let memory = parent.child(fee * 2);
        let (snapshot, calls, _) = snapshot(&memory, Some(row()), false);
        let mut work = ResourceBudget::new(1, n as u64, Deadline::unbounded());
        let mut seen = 0;
        let result = EvidencePointRead {
            memory: &memory,
            maximum_payload_bytes: n,
            deadline: None,
            work: &mut work,
        }
        .require(&snapshot, "tenant-a", "evidence-a", &mut |e| {
            seen += 1;
            assert_eq!(e.locator, evidence().locator);
            assert_eq!(parent.usage().used, fee);
            Ok(true)
        });
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(result.is_ok(), !short);
        assert_eq!(seen, usize::from(!short));
        if short {
            assert!(
                matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "AUTHORITY_RETRIEVAL_MEMORY")
            );
        }
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn zero_candidate_io_or_memory_refuses_before_provider() {
    let n = row().payload.len();
    for (limit, candidates, io) in [
        (1024 * 1024, 0, n as u64),
        (1024 * 1024, 1, 0),
        (0, 1, n as u64),
    ] {
        let memory = SharedMemoryBudget::new(limit);
        let (snapshot, calls, _) = snapshot(&memory, Some(row()), false);
        let mut work = ResourceBudget::new(candidates, io, Deadline::unbounded());
        assert!(
            EvidencePointRead {
                memory: &memory,
                maximum_payload_bytes: n,
                deadline: None,
                work: &mut work
            }
            .require(&snapshot, "tenant-a", "evidence-a", &mut |_| panic!(
                "no callback"
            ))
            .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(memory.usage().peak, 0);
    }
}

#[test]
fn original_io_is_not_replenished_by_a_second_point_and_none_preserves_backend_clock() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let n = row().payload.len();
    let (snapshot, calls, deadline) = snapshot(&memory, Some(row()), false);
    let mut work = ResourceBudget::new(2, n as u64, Deadline::unbounded());
    let mut read = EvidencePointRead {
        memory: &memory,
        maximum_payload_bytes: n,
        deadline: None,
        work: &mut work,
    };
    read.require(&snapshot, "tenant-a", "evidence-a", &mut |_| Ok(true))
        .unwrap();
    assert!(
        matches!(read.require(&snapshot, "tenant-a", "evidence-a", &mut |_| panic!("spent")), Err(Error::Backpressure { ref code, .. }) if code == "BUDGET_EXCEEDED")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(*deadline.lock().unwrap(), None);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn callback_error_and_unwind_drop_body_before_refunding_original_parent() {
    for panic in [false, true] {
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let n = row().payload.len();
        let (snapshot, _, _) = snapshot(&memory, Some(row()), false);
        let mut work = ResourceBudget::new(1, n as u64, Deadline::unbounded());
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            EvidencePointRead {
                memory: &memory,
                maximum_payload_bytes: n,
                deadline: None,
                work: &mut work,
            }
            .require(&snapshot, "tenant-a", "evidence-a", &mut |_| {
                assert!(memory.usage().used > 0);
                if panic {
                    panic!("expected callback unwind");
                }
                Err(Error::Conflict("callback marker".into()))
            })
        }));
        assert_eq!(result.is_err(), panic);
        if !panic {
            assert!(matches!(result.unwrap(), Err(Error::Conflict(ref s)) if s=="callback marker"));
        }
        assert_eq!(work.remaining_io_bytes(), 0);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn missing_identity_and_provider_limit_contracts_are_not_hidden_by_fallback() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let n = row().payload.len();
    for mode in 0..3 {
        let (snapshot, calls, _) = snapshot(&memory, (mode != 0).then(row), mode == 2);
        let mut work = ResourceBudget::new(1, n as u64, Deadline::unbounded());
        let result = EvidencePointRead {
            memory: &memory,
            maximum_payload_bytes: if mode == 2 { n - 1 } else { n },
            deadline: None,
            work: &mut work,
        }
        .require(
            &snapshot,
            if mode == 1 { "tenant-b" } else { "tenant-a" },
            "evidence-a",
            &mut |_| panic!("invalid point"),
        );
        assert!(result.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(memory.usage().used, 0);
        if mode == 0 {
            assert!(matches!(result, Err(Error::NotFound)));
        }
    }
}

#[test]
fn original_operation_endpoint_tightens_provider_and_late_callback_result() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let n = row().payload.len();
    let (snapshot, _, observed) = snapshot(&memory, Some(row()), false);
    let endpoint = Deadline::after(Duration::from_millis(100));
    let mut work = ResourceBudget::new(1, n as u64, Deadline::after(Duration::from_secs(30)));
    let result = EvidencePointRead {
        memory: &memory,
        maximum_payload_bytes: n,
        deadline: Some(endpoint),
        work: &mut work,
    }
    .require(&snapshot, "tenant-a", "evidence-a", &mut |_| {
        while endpoint.check().is_ok() {
            std::thread::yield_now();
        }
        Ok(true)
    });
    assert!(matches!(result, Err(Error::DeadlineExceeded)));
    assert_eq!(*observed.lock().unwrap(), Some(endpoint));
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn delta_projection_uses_the_supplied_parent_and_cumulative_point_budget() {
    let value = evidence();
    let n = row().payload.len();
    let record = DurableRecord::Knowledge(Box::new(state::test_evidence_record(value)));
    for io in [0, n as u64] {
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let (snapshot, calls, _) = snapshot(&memory, Some(row()), false);
        let mut work = ResourceBudget::new(1, io, Deadline::unbounded());
        let result = crate::engine::retention_projection::delta::project_delta_batch(
            &record,
            &snapshot,
            &snapshot,
            1,
            &mut EvidencePointRead {
                memory: &memory,
                maximum_payload_bytes: n,
                deadline: None,
                work: &mut work,
            },
        );
        assert_eq!(result.is_ok(), io > 0);
        assert_eq!(calls.load(Ordering::SeqCst), usize::from(io > 0));
        if let Ok(batch) = result {
            assert_eq!(batch.mutations.len(), 1);
        }
        assert_eq!(memory.usage().used, 0);
    }
}
