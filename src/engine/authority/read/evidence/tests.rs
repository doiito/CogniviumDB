use super::*;
use cognivium_storage_api::{SnapshotBatchVisitor, SnapshotRow, TypeScanOptions};
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct Probe {
    calls: AtomicUsize,
    bytes: AtomicUsize,
}
struct Reader {
    row: Option<SnapshotRow>,
    memory: SharedMemoryBudget,
    before: usize,
    probe: Arc<Probe>,
    broken_limit: bool,
}
impl SnapshotReader for Reader {
    fn get_row(&self, _: &ResourceId) -> cognivium_common::Result<Option<SnapshotRow>> {
        panic!("Evidence retrieval must use the bounded provider operation")
    }
    fn get_row_with_payload_limit(
        &self,
        _: &ResourceId,
        limit: usize,
        options: PointBatchOptions,
    ) -> cognivium_common::Result<Option<SnapshotRow>> {
        options.deadline.unwrap().check()?;
        self.probe.calls.fetch_add(1, Ordering::SeqCst);
        assert!(
            self.memory.usage().used >= self.before + RAW_FACTOR * limit + RAW_FIXED,
            "raw SnapshotRow fee must precede provider materialization"
        );
        if let Some(row) = &self.row {
            if row.payload.len() > limit && !self.broken_limit {
                return Err(cognivium_common::StableError::new(
                    "STORAGE_LIMIT",
                    "bounded fixture point",
                ));
            }
            self.probe
                .bytes
                .fetch_add(row.payload.len(), Ordering::SeqCst);
        }
        Ok(self.row.clone())
    }
    fn scan_type_batches(
        &self,
        _: &str,
        _: usize,
        _: &mut SnapshotBatchVisitor<'_>,
    ) -> cognivium_common::Result<()> {
        panic!("Evidence point must not scan")
    }
}

fn row() -> SnapshotRow {
    let evidence = Evidence {
        id: "evidence-a".into(),
        tenant_id: "tenant-a".into(),
        artifact_uri: "urn:actual".into(),
        content_hash: "sha256:actual".into(),
        locator: "line:1".into(),
        trust: 0.9,
        commit_seq: 5,
        artifact_ref: None,
    };
    let mutation = object_mutation(&evidence).unwrap();
    SnapshotRow {
        resource_id: mutation.resource_id,
        type_url: mutation.type_url,
        commit_seq: CommitSeq(5),
        schema_version: 1,
        payload: mutation.payload,
    }
}
fn options(memory: &SharedMemoryBudget, io: usize) -> TypeScanOptions {
    let deadline = Deadline::after(Duration::from_secs(30));
    TypeScanOptions {
        deadline,
        work: cognivium_common::SharedResourceBudget::new(
            ResourceBudget::new(16, io as u64, deadline),
            memory,
        )
        .unwrap(),
    }
}
fn snapshot(
    memory: &SharedMemoryBudget,
    row: Option<SnapshotRow>,
    broken_limit: bool,
) -> (LocalAuthoritySnapshot, Arc<Probe>) {
    let probe = Arc::new(Probe::default());
    let reader = Reader {
        row,
        memory: memory.clone(),
        before: memory.usage().used,
        probe: probe.clone(),
        broken_limit,
    };
    (
        LocalAuthoritySnapshot {
            requested: 5,
            observed_head: 7,
            objects: Box::new(reader),
            closures: None,
        },
        probe,
    )
}
fn ids() -> Vec<String> {
    vec!["evidence-a".into()]
}
fn memory_error(result: &Result<()>) -> bool {
    matches!(result, Err(Error::Backpressure { code, .. }) if code=="AUTHORITY_RETRIEVAL_MEMORY")
}

#[test]
fn evidence_exact_and_one_short_admit_raw_before_read_and_keep_decoded_owner() {
    for short in [false, true] {
        let parent = SharedMemoryBudget::new(4 * 1024 * 1024);
        let memory = parent.child(8 * 1024 * 1024); // parent, not advertised leaf, constrains admission
        let row = row();
        let n = row.payload.len();
        let options = options(&memory, n);
        let base = memory.usage().used;
        let exact =
            (RAW_FACTOR + RETRIEVAL_DECODER_FACTOR) * n + RAW_FIXED + RETRIEVAL_DECODER_FIXED;
        let competition = parent
            .reserve(parent.available_bytes() - exact + usize::from(short))
            .unwrap();
        let (snapshot, probe) = snapshot(&memory, Some(row), false);
        let mut retained = None;
        let result = snapshot.visit_retrieval_evidence(
            "tenant-a",
            &ids(),
            n,
            &options,
            &memory,
            &mut |item, owner| {
                retained = Some((item, owner));
                Ok(true)
            },
        );
        assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
        if short {
            assert!(memory_error(&result), "one-short outcome: {result:?}");
            assert_eq!(probe.bytes.load(Ordering::SeqCst), 0);
            assert_eq!(memory.usage().used, base);
        } else {
            result.unwrap();
            assert_eq!(retained.as_ref().unwrap().0.artifact_uri, "urn:actual");
            assert_eq!(
                retained.as_ref().unwrap().1.bytes(),
                retrieval_decoder_bytes(n).unwrap()
            );
            assert_eq!(
                memory.usage().used,
                base + retrieval_decoder_bytes(n).unwrap()
            );
            drop(retained);
            assert_eq!(memory.usage().used, base);
        }
        drop(competition);
    }
}

#[test]
fn evidence_full_parent_and_expired_original_clock_refuse_before_provider() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let mut options = options(&memory, 1024 * 1024);
    let (snapshot, probe) = snapshot(&memory, Some(row()), false);
    let pressure = memory.reserve(memory.available_bytes()).unwrap();
    let result = snapshot.visit_retrieval_evidence(
        "tenant-a",
        &ids(),
        1024 * 1024,
        &options,
        &memory,
        &mut |_, _| panic!("must refuse before decode"),
    );
    assert!(memory_error(&result));
    drop(pressure);
    options.deadline = Deadline::after(Duration::ZERO);
    assert!(matches!(
        snapshot.visit_retrieval_evidence(
            "tenant-a",
            &ids(),
            1024 * 1024,
            &options,
            &memory,
            &mut |_, _| panic!("expired point must not decode")
        ),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(probe.calls.load(Ordering::SeqCst), 0);
}

#[test]
fn evidence_points_consume_one_cumulative_io_account_without_materializing_over_limit() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let row = row();
    let n = row.payload.len();
    let options = options(&memory, 2 * n - 1);
    let (snapshot, probe) = snapshot(&memory, Some(row), false);
    let base = memory.usage().used;
    let mut retained = Vec::new();
    let result = snapshot.visit_retrieval_evidence(
        "tenant-a",
        &[ids(), ids()].concat(),
        n,
        &options,
        &memory,
        &mut |item, owner| {
            retained.push((item, owner));
            Ok(true)
        },
    );
    assert!(matches!(result, Err(Error::Backpressure { ref code, .. }) if code=="BUDGET_EXCEEDED"));
    assert_eq!(probe.calls.load(Ordering::SeqCst), 2);
    assert_eq!(probe.bytes.load(Ordering::SeqCst), n);
    assert_eq!(
        options.work.snapshot().unwrap().remaining_io_bytes,
        (n - 1) as u64
    );
    assert_eq!(options.work.snapshot().unwrap().remaining_candidates, 14);
    drop(retained);
    assert_eq!(memory.usage().used, base);
}

#[test]
fn evidence_wrong_identity_type_version_and_broken_provider_release_all_fees() {
    for kind in 0..7 {
        let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
        let mut row = row();
        let n = row.payload.len();
        match kind {
            0 => row.type_url = "wrong-type".into(),
            1 => row.resource_id = ResourceId::parse("wrong-key").unwrap(),
            2 => row.commit_seq = CommitSeq(6),
            3 => row.schema_version = 2,
            _ => {}
        }
        let options = options(&memory, n);
        let (snapshot, _) = snapshot(&memory, Some(row), kind == 6);
        let base = memory.usage().used;
        let tenant = if kind == 4 { "tenant-b" } else { "tenant-a" };
        let ids = if kind == 5 {
            vec!["wrong-id".into()]
        } else {
            ids()
        };
        let result = snapshot.visit_retrieval_evidence(
            tenant,
            &ids,
            n - usize::from(kind == 6),
            &options,
            &memory,
            &mut |_, _| panic!("corrupt point reached visitor"),
        );
        if kind == 6 {
            assert!(
                matches!(result, Err(Error::Conflict(ref message)) if message.contains("POINT_BUDGET_CONTRACT"))
            );
        } else {
            assert!(
                matches!(result, Err(Error::Corruption { .. })),
                "kind {kind}: {result:?}"
            );
        }
        assert_eq!(memory.usage().used, base);
    }
}

#[test]
fn evidence_missing_points_and_visitor_errors_refund_raw_and_decoder_charges() {
    for missing in [false, true] {
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let options = options(&memory, 1024 * 1024);
        let (snapshot, probe) = snapshot(&memory, (!missing).then(row), false);
        let base = memory.usage().used;
        let result = snapshot.visit_retrieval_evidence(
            "tenant-a",
            &ids(),
            1024 * 1024,
            &options,
            &memory,
            &mut |item, owner| {
                let owned = (item, owner);
                assert_eq!(owned.0.id, "evidence-a");
                Err(Error::Forbidden)
            },
        );
        assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
        if missing {
            result.unwrap();
        } else {
            assert!(matches!(result, Err(Error::Forbidden)));
        }
        assert_eq!(memory.usage().used, base);
    }
}
