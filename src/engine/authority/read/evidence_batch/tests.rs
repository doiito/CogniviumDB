use super::*;
use cognivium_common::{SharedResourceBudget, StableError};
use cognivium_storage_api::{SnapshotBatchVisitor, SnapshotRow};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
struct Probe {
    batches: Mutex<Vec<usize>>,
    points: AtomicUsize,
    materialized: AtomicUsize,
    deadlines: Mutex<Vec<Deadline>>,
}

struct Reader {
    rows: BTreeMap<ResourceId, SnapshotRow>,
    memory: SharedMemoryBudget,
    before: usize,
    probe: Arc<Probe>,
    maximum_batch: usize,
    supported: bool,
    broken: u8,
    late: bool,
}

impl Reader {
    fn find(
        &self,
        key: &ResourceId,
        maximum: usize,
    ) -> cognivium_common::Result<Option<&SnapshotRow>> {
        let row = self.rows.get(key);
        if row.is_some_and(|row| row.payload.len() > maximum) && self.broken != 2 {
            return Err(StableError::new("STORAGE_LIMIT", "fixture per-row limit"));
        }
        Ok(row)
    }

    fn observe(&self, deadline: Deadline) -> cognivium_common::Result<()> {
        deadline.check()?;
        self.probe.deadlines.lock().unwrap().push(deadline);
        if self.late {
            while deadline.check().is_ok() {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        Ok(())
    }
}

impl SnapshotReader for Reader {
    fn get_row(&self, _: &ResourceId) -> cognivium_common::Result<Option<SnapshotRow>> {
        panic!("an ordinary point is never an Evidence batch fallback")
    }

    fn get_row_with_payload_limit(
        &self,
        key: &ResourceId,
        maximum: usize,
        options: PointBatchOptions,
    ) -> cognivium_common::Result<Option<SnapshotRow>> {
        self.probe.points.fetch_add(1, Ordering::SeqCst);
        self.observe(options.deadline.unwrap())?;
        assert!(self.memory.usage().used >= self.before + 2 * maximum + 4096);
        let row = self.find(key, maximum)?;
        if let Some(row) = row {
            self.probe
                .materialized
                .fetch_add(row.payload.len(), Ordering::SeqCst);
        }
        Ok(row.cloned())
    }

    fn get_rows_with_payload_limits(
        &self,
        ids: &[ResourceId],
        maximum: usize,
        peak: usize,
        options: PointBatchOptions,
    ) -> cognivium_common::Result<Vec<Option<SnapshotRow>>> {
        self.probe.batches.lock().unwrap().push(ids.len());
        self.observe(options.deadline.unwrap())?;
        assert!(self.memory.usage().used >= self.before + peak + ids.len() * KEY_PER_SLOT);
        if !self.supported {
            return Err(StableError::new(
                "UNSUPPORTED_STORAGE_OPERATION",
                "fixture legacy batch",
            ));
        }
        if ids.len() > self.maximum_batch {
            return Err(StableError::new("STORAGE_LIMIT", "fixture batch ceiling"));
        }
        let mut bytes = 0;
        for id in ids {
            bytes += self.find(id, maximum)?.map_or(0, |row| row.payload.len());
        }
        if 2 * bytes + ids.len() * 256 > peak && self.broken != 3 {
            return Err(StableError::new(
                "STORAGE_LIMIT",
                "fixture materialization peak",
            ));
        }
        let mut rows: Vec<_> = ids.iter().map(|id| self.rows.get(id).cloned()).collect();
        self.probe.materialized.fetch_add(bytes, Ordering::SeqCst);
        match self.broken {
            1 => {
                rows.pop();
            }
            4 => rows.swap(0, 1),
            _ => {}
        }
        Ok(rows)
    }

    fn scan_type_batches(
        &self,
        _: &str,
        _: usize,
        _: &mut SnapshotBatchVisitor<'_>,
    ) -> cognivium_common::Result<()> {
        panic!("Evidence batch must not scan")
    }
}

fn row(id: &str) -> SnapshotRow {
    let value = Evidence {
        id: id.into(),
        tenant_id: "tenant-a".into(),
        artifact_uri: format!("urn:{id}"),
        content_hash: "sha256:actual".into(),
        locator: "中文位置".into(),
        trust: 0.9,
        commit_seq: 5,
        artifact_ref: None,
    };
    let mutation = object_mutation(&value).unwrap();
    SnapshotRow {
        resource_id: mutation.resource_id,
        type_url: mutation.type_url,
        commit_seq: CommitSeq(5),
        schema_version: 1,
        payload: mutation.payload,
    }
}

fn options(memory: &SharedMemoryBudget, candidates: usize, io: usize) -> TypeScanOptions {
    let deadline = Deadline::after(Duration::from_secs(30));
    TypeScanOptions {
        deadline,
        work: SharedResourceBudget::new(
            ResourceBudget::new(candidates, io as u64, deadline),
            memory,
        )
        .unwrap(),
    }
}

fn reader(memory: &SharedMemoryBudget) -> Reader {
    Reader {
        rows: [row("evidence-a"), row("evidence-b")]
            .into_iter()
            .map(|row| (row.resource_id.clone(), row))
            .collect(),
        memory: memory.clone(),
        before: memory.usage().used,
        probe: Arc::default(),
        maximum_batch: 256,
        supported: true,
        broken: 0,
        late: false,
    }
}

fn snapshot(reader: Reader) -> LocalAuthoritySnapshot {
    LocalAuthoritySnapshot {
        requested: 5,
        observed_head: 7,
        objects: Box::new(reader),
        closures: None,
    }
}

fn ids() -> Vec<String> {
    vec!["evidence-a".into(), "evidence-b".into()]
}

#[test]
fn batch_prepays_provider_and_decoder_preserves_order_duplicate_missing_and_exact_work() {
    let parent = SharedMemoryBudget::new(4 * 1024 * 1024);
    let memory = parent.child(16 * 1024 * 1024);
    let options = options(&memory, 4, 1024 * 1024);
    let base = memory.usage().used;
    let reader = reader(&memory);
    let probe = reader.probe.clone();
    let snapshot = snapshot(reader);
    let input = vec![
        "evidence-b".into(),
        "missing".into(),
        "evidence-a".into(),
        "evidence-b".into(),
    ];
    let mut visited = Vec::new();
    snapshot
        .visit_evidence_batch_bounded(
            "tenant-a",
            &input,
            4096,
            &options,
            &memory,
            &mut |slot, value| {
                if let Some(value) = value {
                    assert!(
                        memory.usage().used
                            >= base
                                + retrieval_decoder_bytes(row(&value.id).payload.len()).unwrap()
                    );
                    assert_eq!(value.artifact_uri, format!("urn:{}", value.id));
                }
                visited.push((slot, value.map(|value| value.id.clone())));
                Ok(true)
            },
        )
        .unwrap();
    assert_eq!(
        visited,
        vec![
            (0, Some("evidence-b".into())),
            (1, None),
            (2, Some("evidence-a".into())),
            (3, Some("evidence-b".into()))
        ]
    );
    assert_eq!(*probe.batches.lock().unwrap(), [4]);
    assert_eq!(probe.points.load(Ordering::SeqCst), 0);
    let work = options.work.snapshot().unwrap();
    assert_eq!(work.remaining_candidates, 0);
    assert_eq!(
        work.remaining_io_bytes,
        (1024 * 1024 - probe.materialized.load(Ordering::SeqCst)) as u64
    );
    assert_eq!(memory.usage().used, base);
    drop(options);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn tight_io_uses_bounded_points_and_one_short_never_materializes_the_second_payload() {
    for short in [false, true] {
        let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
        let bytes = row("evidence-a").payload.len() + row("evidence-b").payload.len();
        let options = options(&memory, 2, bytes - usize::from(short));
        let reader = reader(&memory);
        let probe = reader.probe.clone();
        let base = memory.usage().used;
        let mut visited = 0;
        let result = snapshot(reader).visit_evidence_batch_bounded(
            "tenant-a",
            &ids(),
            4096,
            &options,
            &memory,
            &mut |_, _| {
                visited += 1;
                Ok(true)
            },
        );
        assert!(probe.batches.lock().unwrap().is_empty());
        assert_eq!(probe.points.load(Ordering::SeqCst), 2);
        assert_eq!(options.work.snapshot().unwrap().remaining_candidates, 0);
        if short {
            assert!(
                matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "BUDGET_EXCEEDED")
            );
            assert_eq!(visited, 1);
            assert_eq!(
                probe.materialized.load(Ordering::SeqCst),
                row("evidence-a").payload.len()
            );
        } else {
            result.unwrap();
            assert_eq!(visited, 2);
            assert_eq!(options.work.snapshot().unwrap().remaining_io_bytes, 0);
        }
        assert_eq!(memory.usage().used, base);
    }
}

#[test]
fn refusal_bisects_with_finite_depth_and_never_refunds_original_work() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let options = options(&memory, 256 * 9, 16 * 1024 * 1024);
    let mut reader = reader(&memory);
    reader.maximum_batch = 0;
    let probe = reader.probe.clone();
    let base = memory.usage().used;
    let input = vec!["evidence-a".into(); 256];
    let mut visited = 0;
    snapshot(reader)
        .visit_evidence_batch_bounded(
            "tenant-a",
            &input,
            4096,
            &options,
            &memory,
            &mut |slot, value| {
                assert_eq!(slot, visited);
                assert!(value.is_some());
                visited += 1;
                Ok(true)
            },
        )
        .unwrap();
    assert_eq!(visited, 256);
    assert_eq!(probe.batches.lock().unwrap().len(), 255);
    assert_eq!(probe.points.load(Ordering::SeqCst), 256);
    assert_eq!(options.work.snapshot().unwrap().remaining_candidates, 0);
    assert_eq!(memory.usage().used, base);
}

#[test]
fn failed_batch_cannot_reset_a_too_small_original_candidate_account() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let options = options(&memory, 2, 1024 * 1024);
    let mut reader = reader(&memory);
    reader.maximum_batch = 0;
    let probe = reader.probe.clone();
    let base = memory.usage().used;
    let result = snapshot(reader).visit_evidence_batch_bounded(
        "tenant-a",
        &ids(),
        4096,
        &options,
        &memory,
        &mut |_, _| panic!("exhausted retry must not decode"),
    );
    assert!(
        matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "BUDGET_EXCEEDED")
    );
    assert_eq!(*probe.batches.lock().unwrap(), [2]);
    assert_eq!(probe.points.load(Ordering::SeqCst), 0);
    assert_eq!(options.work.snapshot().unwrap().remaining_candidates, 0);
    assert_eq!(memory.usage().used, base);
}

#[test]
fn legacy_batch_fallback_remains_bounded_and_pays_failed_attempt() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let options = options(&memory, 4, 1024 * 1024);
    let mut reader = reader(&memory);
    reader.supported = false;
    let probe = reader.probe.clone();
    let base = memory.usage().used;
    let mut visited = 0;
    snapshot(reader)
        .visit_evidence_batch_bounded("tenant-a", &ids(), 4096, &options, &memory, &mut |_, _| {
            visited += 1;
            Ok(true)
        })
        .unwrap();
    assert_eq!(visited, 2);
    assert_eq!(*probe.batches.lock().unwrap(), [2]);
    assert_eq!(probe.points.load(Ordering::SeqCst), 2);
    assert_eq!(options.work.snapshot().unwrap().remaining_candidates, 0);
    assert_eq!(memory.usage().used, base);
}

#[test]
fn early_stop_error_and_unwind_drop_entire_batch_before_refunding_raw_owner() {
    for exit in 0..3 {
        let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
        let options = options(&memory, 2, 1024 * 1024);
        let reader = reader(&memory);
        let base = memory.usage().used;
        let mut visited = 0;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            snapshot(reader).visit_evidence_batch_bounded(
                "tenant-a",
                &ids(),
                4096,
                &options,
                &memory,
                &mut |_, value| {
                    visited += 1;
                    assert!(value.is_some());
                    match exit {
                        0 => Ok(false),
                        1 => Err(Error::Forbidden),
                        _ => panic!("fixture unwind"),
                    }
                },
            )
        }));
        match exit {
            0 => result.unwrap().unwrap(),
            1 => assert!(matches!(result.unwrap(), Err(Error::Forbidden))),
            _ => assert!(result.is_err()),
        }
        assert_eq!(visited, 1);
        assert_eq!(memory.usage().used, base);
        assert_eq!(options.work.snapshot().unwrap().remaining_candidates, 0);
    }
}

#[test]
fn invalid_slots_oversized_and_reordered_provider_fail_closed_without_leaking_fees() {
    for broken in [1, 2, 4] {
        let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
        let options = options(&memory, 32, 1024 * 1024);
        let mut reader = reader(&memory);
        reader.broken = broken;
        let base = memory.usage().used;
        let maximum = if broken == 2 { 1 } else { 4096 };
        let result = snapshot(reader).visit_evidence_batch_bounded(
            "tenant-a",
            &ids(),
            maximum,
            &options,
            &memory,
            &mut |_, _| panic!("invalid batch reached visitor"),
        );
        if broken == 4 {
            assert!(matches!(result, Err(Error::Corruption { .. })));
        } else {
            assert!(
                matches!(result, Err(Error::Conflict(ref message)) if message.contains("POINT_BUDGET_CONTRACT"))
            );
        }
        assert_eq!(memory.usage().used, base);
    }
}

#[test]
fn provider_cannot_hide_cumulative_payload_overflow_behind_valid_per_row_limits() {
    let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let options = options(&memory, 64, 1024 * 1024);
    let mut reader = reader(&memory);
    reader.broken = 3;
    for row in reader.rows.values_mut() {
        row.payload.resize(6000, b' ');
    }
    let base = memory.usage().used;
    let result = snapshot(reader).visit_evidence_batch_bounded(
        "tenant-a",
        &vec!["evidence-a".into(); 64],
        8192,
        &options,
        &memory,
        &mut |_, _| panic!("a batch exceeding its peak must not decode"),
    );
    assert!(
        matches!(result, Err(Error::Conflict(ref message)) if message.contains("POINT_BUDGET_CONTRACT"))
    );
    assert_eq!(memory.usage().used, base);
    assert_eq!(options.work.snapshot().unwrap().remaining_candidates, 0);
}

#[test]
fn parent_pressure_expiration_and_zero_io_refuse_before_any_provider() {
    for kind in 0..4 {
        let parent = SharedMemoryBudget::new(1024 * 1024);
        let memory = parent.child(4 * 1024 * 1024);
        let mut options = options(
            &memory,
            if kind == 3 { 0 } else { 2 },
            if kind == 2 { 0 } else { 1024 * 1024 },
        );
        if kind == 1 {
            options.deadline = Deadline::after(Duration::ZERO);
        }
        let reader = reader(&memory);
        let probe = reader.probe.clone();
        let pressure = (kind == 0).then(|| parent.reserve(parent.available_bytes()).unwrap());
        assert!(
            snapshot(reader)
                .visit_evidence_batch_bounded(
                    "tenant-a",
                    &ids(),
                    4096,
                    &options,
                    &memory,
                    &mut |_, _| panic!("preflight refusal must not decode")
                )
                .is_err()
        );
        assert!(probe.batches.lock().unwrap().is_empty());
        assert_eq!(probe.points.load(Ordering::SeqCst), 0);
        drop(pressure);
        drop(options);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn batch_and_point_fallback_receive_earlier_original_clock_and_reject_late_missing() {
    for tight_io in [false, true] {
        let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
        let mut options = options(&memory, 4, if tight_io { 1 } else { 1024 * 1024 });
        options.deadline = Deadline::after(Duration::from_millis(50));
        let mut reader = reader(&memory);
        reader.rows.clear();
        reader.late = true;
        let probe = reader.probe.clone();
        let base = memory.usage().used;
        let result = snapshot(reader).visit_evidence_batch_bounded(
            "tenant-a",
            &ids(),
            4096,
            &options,
            &memory,
            &mut |_, _| panic!("late missing must not be published"),
        );
        assert!(matches!(result, Err(Error::DeadlineExceeded)));
        assert_eq!(*probe.deadlines.lock().unwrap(), [options.deadline]);
        assert_eq!(memory.usage().used, base);
    }
}

#[test]
fn earlier_work_clock_also_covers_callback_and_final_publication() {
    for tight_io in [false, true] {
        let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
        let original = Deadline::after(Duration::from_millis(50));
        let options = TypeScanOptions {
            deadline: Deadline::after(Duration::from_secs(30)),
            work: SharedResourceBudget::new(
                ResourceBudget::new(4, if tight_io { 4096 } else { 1024 * 1024 }, original),
                &memory,
            )
            .unwrap(),
        };
        let reader = reader(&memory);
        let probe = reader.probe.clone();
        let base = memory.usage().used;
        let mut visited = 0;
        let result = snapshot(reader).visit_evidence_batch_bounded(
            "tenant-a",
            &ids(),
            4096,
            &options,
            &memory,
            &mut |_, _| {
                visited += 1;
                while original.check().is_ok() {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Ok(false)
            },
        );
        assert!(matches!(result, Err(Error::DeadlineExceeded)));
        assert_eq!(visited, 1);
        assert_eq!(*probe.deadlines.lock().unwrap(), [original]);
        assert_eq!(memory.usage().used, base);
    }
}

#[test]
fn empty_and_oversized_batches_do_not_enter_provider_or_consume_work() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let options = options(&memory, 2, 1024 * 1024);
    let reader = reader(&memory);
    let probe = reader.probe.clone();
    let snapshot = snapshot(reader);
    snapshot
        .visit_evidence_batch_bounded("tenant-a", &[], 4096, &options, &memory, &mut |_, _| {
            panic!("empty")
        })
        .unwrap();
    assert!(matches!(
        snapshot.visit_evidence_batch_bounded(
            "tenant-a",
            &vec!["evidence-a".into(); 257],
            4096,
            &options,
            &memory,
            &mut |_, _| panic!("oversized")
        ),
        Err(Error::InvalidInput(_))
    ));
    assert!(probe.batches.lock().unwrap().is_empty());
    assert_eq!(probe.points.load(Ordering::SeqCst), 0);
    assert_eq!(options.work.snapshot().unwrap().remaining_candidates, 2);
}
