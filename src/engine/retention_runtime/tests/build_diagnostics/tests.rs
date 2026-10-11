use cognivium_common::{ResourceBudget, StableError};
use cognivium_resource_governor::{
    DeviceIoGovernor, DeviceIoOperationLimits, IoClass, IoGovernorConfig, IoOutcome, IoRequest,
    WorkloadId,
};

use super::*;

struct Fixture {
    memory: SharedMemoryBudget,
    governor: DeviceIoGovernor,
    io: DeviceIoScopedOperation,
    source: SharedResourceBudget,
    verification: SharedResourceBudget,
}

impl Fixture {
    fn new() -> Self {
        let memory = SharedMemoryBudget::new(64 * 1024);
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let io = governor
            .observe_scoped_operation(
                &memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1024,
                    maximum_metadata_operations: 8,
                },
                Deadline::unbounded(),
            )
            .unwrap();
        let source =
            SharedResourceBudget::new(ResourceBudget::new(16, 32, Deadline::unbounded()), &memory)
                .unwrap();
        let verification =
            SharedResourceBudget::new(ResourceBudget::new(8, 64, Deadline::unbounded()), &memory)
                .unwrap();
        Self {
            memory,
            governor,
            io,
            source,
            verification,
        }
    }

    fn accounts(&self) -> BuildAccounts<'_> {
        BuildAccounts {
            memory: &self.memory,
            deadline: Deadline::unbounded(),
            io: &self.io,
            source_work: &self.source,
            verification: Some(&self.verification),
        }
    }
}

#[test]
fn actual_reservation_is_rejected_at_parent_limit_and_released() {
    let bytes = size_of::<BuildDiagnostics>();
    assert!(bytes <= 4096);
    let memory = SharedMemoryBudget::new(bytes - 1);
    assert!(BuildDiagnostics::new(&memory).is_err());
    assert_eq!(memory.usage().used, 0);
    let memory = SharedMemoryBudget::new(bytes);
    let diagnostics = BuildDiagnostics::new(&memory).unwrap();
    assert_eq!(memory.usage().used, bytes);
    drop(diagnostics);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn observes_actual_accounts_without_consuming_resetting_or_sealing() {
    let fixture = Fixture::new();
    let baseline = fixture.memory.usage().used;
    let mut diagnostics = BuildDiagnostics::new(&fixture.memory).unwrap();
    let accounts = fixture.accounts();
    let before_source = fixture.source.snapshot().unwrap();
    let before_verify = fixture.verification.snapshot().unwrap();
    let before_io = fixture.io.receipt().unwrap();
    diagnostics.record("before", accounts, false);
    assert_eq!(fixture.source.snapshot().unwrap(), before_source);
    assert_eq!(fixture.verification.snapshot().unwrap(), before_verify);
    assert_eq!(fixture.io.receipt().unwrap(), before_io);
    let result = diagnostics
        .observe("actual-work", accounts, || {
            fixture
                .source
                .with_budget(|budget| budget.consume_candidates(2))?;
            fixture
                .verification
                .with_budget(|budget| budget.consume_io(10))?;
            fixture.io.run(|| {
                fixture
                    .governor
                    .acquire_default(IoRequest::read(IoClass::Maintenance, WorkloadId(404), 7))?
                    .finish(7, IoOutcome::Success)
            })?;
            Ok(123)
        })
        .unwrap();
    assert_eq!(result, 123);
    let snapshot = diagnostics.timeline.marks().last().unwrap().snapshot;
    assert_eq!(snapshot.source_work.unwrap().remaining_candidates, 14);
    assert_eq!(snapshot.source_work.unwrap().remaining_io_bytes, 32);
    assert!(snapshot.source_work.unwrap().deadline_matches);
    assert!(snapshot.verification.unwrap().deadline_matches);
    assert_eq!(snapshot.verification.unwrap().remaining_io_bytes, 54);
    assert_eq!(snapshot.io.unwrap().completed_read_bytes, 7);
    assert_eq!(snapshot.io.unwrap().metadata_operations, 0);
    assert_eq!(snapshot.deadline_remaining, Duration::MAX);
    assert!(!snapshot.failed);
    fixture.io.run(|| Ok(())).unwrap();
    assert_eq!(snapshot.io.unwrap(), fixture.io.seal().unwrap());
    assert_eq!(
        snapshot.memory.used,
        baseline + size_of::<BuildDiagnostics>()
    );
    drop(diagnostics);
    assert_eq!(fixture.memory.usage().used, baseline);
}

#[test]
fn saturation_and_unavailable_observation_preserve_original_error_and_deadline() {
    let fixture = Fixture::new();
    let mut diagnostics = BuildDiagnostics::new(&fixture.memory).unwrap();
    let accounts = BuildAccounts {
        deadline: Deadline::after(Duration::ZERO),
        verification: None,
        ..fixture.accounts()
    };
    for _ in 0..8 {
        diagnostics.record("bounded", accounts, false);
    }
    let mut original = StableError::new("ORIGINAL_ERROR", "original allocation");
    original.retryable = true;
    let pointer = original.message.as_ptr();
    let returned = diagnostics
        .observe::<()>("overflow", accounts, || Err(original))
        .unwrap_err();
    assert_eq!(returned.code, "ORIGINAL_ERROR");
    assert_eq!(returned.message.as_ptr(), pointer);
    assert!(returned.retryable);
    assert!(diagnostics.capture_failed);
    assert_eq!(diagnostics.timeline.marks().count(), 8);
    assert!(
        !diagnostics
            .timeline
            .marks()
            .last()
            .unwrap()
            .snapshot
            .source_work
            .unwrap()
            .deadline_matches
    );
    assert_eq!(
        diagnostics
            .timeline
            .marks()
            .last()
            .unwrap()
            .snapshot
            .deadline_remaining,
        Duration::ZERO
    );
    assert!(
        diagnostics
            .timeline
            .marks()
            .last()
            .unwrap()
            .snapshot
            .verification
            .is_none()
    );

    let mut fresh = BuildDiagnostics::new(&fixture.memory).unwrap();
    let _ = std::panic::catch_unwind(|| {
        fixture
            .source
            .with_budget::<()>(|_| panic!("poison actual observer"))
    });
    let result = fresh
        .observe::<()>("failed", fixture.accounts(), || {
            Err(StableError::new("KEEP", "same result"))
        })
        .unwrap_err();
    assert_eq!(result.code, "KEEP");
    let snapshot = fresh.timeline.marks().next().unwrap().snapshot;
    assert!(snapshot.failed);
    assert!(snapshot.source_work.is_none());
    assert!(snapshot.io.is_some());
    assert!(snapshot.verification.is_some());
}

#[test]
fn deferred_output_uses_owned_marks_and_writer_errors_are_not_panics() {
    let fixture = Fixture::new();
    let mut diagnostics = BuildDiagnostics::new(&fixture.memory).unwrap();
    diagnostics.record("owned", fixture.accounts(), false);
    fixture
        .source
        .with_budget(|budget| budget.consume_candidates(3))
        .unwrap();
    let mut output = Vec::new();
    diagnostics.write_to(&mut output).unwrap();
    let text = std::str::from_utf8(&output).unwrap();
    assert!(text.contains("phase=owned"));
    assert!(text.contains("remaining_candidates: 16"));
    assert!(!text.contains("Deadline"));
    struct BrokenWriter;
    impl Write for BrokenWriter {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("closed"))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    assert!(diagnostics.write_to(&mut BrokenWriter).is_err());
    assert_eq!(fixture.source.snapshot().unwrap().remaining_candidates, 13);
    assert_eq!(fixture.io.receipt().unwrap(), Default::default());
}

#[test]
fn opt_in_wall_marks_leave_accounts_deadline_and_disabled_output_unchanged() {
    let fixture = Fixture::new();
    for enabled in [false, true] {
        let mut diagnostics = BuildDiagnostics::with_sync_trace(&fixture.memory, enabled).unwrap();
        let before_source = fixture.source.snapshot().unwrap();
        let before_io = fixture.io.receipt().unwrap();
        let before = sync_trace::timestamp().unwrap();
        diagnostics.record("before", fixture.accounts(), false);
        let after = sync_trace::timestamp().unwrap();
        let snapshot = diagnostics.timeline.marks().next().unwrap().snapshot;
        if enabled {
            assert!((before..=after).contains(&snapshot.wall_unix_ns.unwrap()));
        } else {
            assert!(snapshot.wall_unix_ns.is_none());
        }
        let mut output = Vec::new();
        diagnostics.write_to(&mut output).unwrap();
        let text = std::str::from_utf8(&output).unwrap();
        assert_eq!(text.contains("RETENTION_BUILD_SYNC_PHASE "), enabled);
        assert_eq!(text.lines().count(), if enabled { 3 } else { 2 });
        assert_eq!(fixture.source.snapshot().unwrap(), before_source);
        assert_eq!(fixture.io.receipt().unwrap(), before_io);
        assert_eq!(snapshot.deadline_remaining, Duration::MAX);
    }
}

mod bench;

#[test]
fn instance_snapshot_is_owned_closed_escaped_and_preserves_failed_deadline() {
    let fixture = Fixture::new();
    let root = Path::new("/private/root\nquote\"");
    let mut diagnostics = BuildDiagnostics::with_sync_trace(&fixture.memory, true)
        .unwrap()
        .with_sync_root(root);
    assert_eq!(diagnostics.sync_root, Some(root));
    let accounts = BuildAccounts {
        deadline: Deadline::after(Duration::ZERO),
        ..fixture.accounts()
    };
    let error = diagnostics
        .observe::<()>("publish-open", accounts, || {
            Err(StableError::new(
                "ORIGINAL",
                "not included in diagnostic snapshot",
            ))
        })
        .unwrap_err();
    assert_eq!(error.code, "ORIGINAL");
    let owned = diagnostics.timeline.marks().next().unwrap().snapshot;
    fixture
        .source
        .with_budget(|budget| budget.consume_candidates(1))
        .unwrap();
    let mut output = Vec::new();
    diagnostics.write_to(&mut output).unwrap();
    // Only the real build emits a scoped event at Drop in a concurrent batch.
    diagnostics.sync_root = None;
    let text = std::str::from_utf8(&output).unwrap();
    let line = text.lines().next().unwrap();
    let value: serde_json::Value =
        serde_json::from_str(line.strip_prefix("RETENTION_BUILD_SYNC_SNAPSHOT ").unwrap()).unwrap();
    assert_eq!(value.as_object().unwrap().len(), 4);
    assert_eq!(value["pid"], std::process::id());
    assert_eq!(value["root"], root.to_str().unwrap());
    assert_eq!(value["capture_failed"], false);
    let phase = &value["phases"][0];
    assert_eq!(value["phases"].as_array().unwrap().len(), 1);
    assert_eq!(phase.as_object().unwrap().len(), 6);
    assert_eq!(phase["failed"], true);
    assert_eq!(phase["remaining_ns"], "0");
    assert_eq!(phase["unix_ns"], owned.wall_unix_ns.unwrap().to_string());
    assert!(!line.contains("ORIGINAL"));
    assert!(!line.contains("not included"));
    assert_eq!(fixture.source.snapshot().unwrap().remaining_candidates, 15);
    assert_eq!(fixture.io.receipt().unwrap(), Default::default());
}

#[test]
fn disabled_instance_binding_adds_no_event_or_second_parent_reservation() {
    let fixture = Fixture::new();
    let baseline = fixture.memory.usage().used;
    let mut diagnostics = BuildDiagnostics::with_sync_trace(&fixture.memory, false)
        .unwrap()
        .with_sync_root(Path::new("/private/root"));
    assert!(diagnostics.sync_root.is_none());
    assert_eq!(
        fixture.memory.usage().used,
        baseline + size_of::<BuildDiagnostics>()
    );
    diagnostics.record("initial", fixture.accounts(), false);
    let mut output = Vec::new();
    diagnostics.write_to(&mut output).unwrap();
    let text = std::str::from_utf8(&output).unwrap();
    assert!(!text.contains("RETENTION_BUILD_SYNC_"));
    assert!(!text.contains("/private/root"));
    assert!(
        diagnostics
            .timeline
            .marks()
            .next()
            .unwrap()
            .snapshot
            .wall_unix_ns
            .is_none()
    );
    drop(diagnostics);
    assert_eq!(fixture.memory.usage().used, baseline);
}

#[test]
fn maximum_instance_snapshot_is_bounded_and_invalid_inputs_write_no_prefix() {
    let fixture = Fixture::new();
    let mut diagnostics = BuildDiagnostics::with_sync_trace(&fixture.memory, true).unwrap();
    diagnostics.record("initial", fixture.accounts(), false);
    let mut snapshot = diagnostics.timeline.marks().next().unwrap().snapshot;
    snapshot.wall_unix_ns = Some(u128::MAX);
    snapshot.deadline_remaining = Duration::MAX;
    diagnostics.timeline = PhaseTimeline::new();
    const LABEL: &str = concat!(
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    );
    for _ in 0..8 {
        diagnostics.timeline.capture(LABEL, || snapshot).unwrap();
    }
    diagnostics.capture_failed = true;
    let root = format!("/{}", "\u{1f}".repeat(4095));
    let mut output = Vec::new();
    batch_trace::write_snapshot(&mut output, Path::new(&root), &diagnostics).unwrap();
    assert!(output.len() <= 32768);
    assert_eq!(output.iter().filter(|&&value| value == b'\n').count(), 1);
    let text = std::str::from_utf8(&output).unwrap();
    let value: serde_json::Value =
        serde_json::from_str(text.strip_prefix("RETENTION_BUILD_SYNC_SNAPSHOT ").unwrap()).unwrap();
    assert_eq!(value["capture_failed"], true);
    assert_eq!(value["phases"].as_array().unwrap().len(), 8);
    assert_eq!(value["phases"][7]["unix_ns"], u128::MAX.to_string());
    assert_eq!(
        value["phases"][7]["remaining_ns"],
        Duration::MAX.as_nanos().to_string()
    );
    for invalid in [
        "",
        "relative",
        "/",
        "/root/",
        &format!("/{}", "a".repeat(4096)),
    ] {
        let mut output = Vec::new();
        assert!(
            batch_trace::write_snapshot(&mut output, Path::new(invalid), &diagnostics).is_err()
        );
        assert!(output.is_empty());
    }
    for invalid in ["", "payload/path", "a\nsecret"] {
        diagnostics.timeline = PhaseTimeline::new();
        diagnostics.timeline.capture(invalid, || snapshot).unwrap();
        let mut output = Vec::new();
        assert!(
            batch_trace::write_snapshot(&mut output, Path::new("/root"), &diagnostics).is_err()
        );
        assert!(output.is_empty());
    }
    struct BrokenWriter;
    impl Write for BrokenWriter {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("closed"))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    diagnostics.timeline = PhaseTimeline::new();
    assert!(
        batch_trace::write_snapshot(&mut BrokenWriter, Path::new("/root"), &diagnostics).is_err()
    );
}
