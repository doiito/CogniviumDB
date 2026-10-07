use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, Result, SharedMemoryBudget, StableError};
use cognivium_retention_api::source::RetentionGenerationSource;
use cognivium_retention_api::{
    ChunkValue, ClaimValue, EvidenceValue, RetentionAuthorityBinding, RetentionKey,
    RetentionRecord, RetentionTable, ScheduleValue,
};

use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Normal,
    Drift,
    WrongTable,
    Error,
}

#[derive(Debug)]
struct Source {
    binding: RetentionAuthorityBinding,
    other: RetentionAuthorityBinding,
    drifted: AtomicBool,
    memory: SharedMemoryBudget,
    records: Vec<RetentionRecord>,
    calls: [AtomicUsize; 5],
    mode: Mode,
}

impl RetentionGenerationSource for Source {
    fn authority(&self) -> &RetentionAuthorityBinding {
        if self.drifted.load(Ordering::Relaxed) {
            &self.other
        } else {
            &self.binding
        }
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.memory.shares_account(memory)
    }
    fn scan_table(
        &self,
        table: RetentionTable,
        deadline: Deadline,
        sink: &mut RetentionExternalRecordSink<'_>,
    ) -> Result<()> {
        deadline.check()?;
        self.calls[table as usize - 1].fetch_add(1, Ordering::Relaxed);
        if self.mode == Mode::WrongTable {
            sink(self.records[0].clone())?;
            return Ok(());
        }
        for record in self.records.iter().filter(|r| r.table() == table) {
            if !sink(record.clone())? {
                break;
            }
        }
        Ok(())
    }
    fn scan_all(
        &self,
        deadline: Deadline,
        sink: &mut RetentionExternalRecordSink<'_>,
    ) -> Result<()> {
        deadline.check()?;
        self.calls[4].fetch_add(1, Ordering::Relaxed);
        if self.mode == Mode::Error {
            return Err(StableError::new("TEST_SOURCE", "injected"));
        }
        for record in &self.records {
            if !sink(record.clone())? {
                break;
            }
        }
        if self.mode == Mode::Drift {
            self.drifted.store(true, Ordering::Relaxed);
        }
        Ok(())
    }
}

fn records() -> Vec<RetentionRecord> {
    vec![
        RetentionRecord::Schedule {
            key: RetentionKey::Schedule {
                tenant: "租户".into(),
                retention_until: 7,
                artifact_id: "a".into(),
            },
            value: ScheduleValue {
                artifact_version: 1,
                artifact_system_from: 1,
                retention_class: "standard".into(),
                legal_hold: false,
            },
        },
        RetentionRecord::Claim {
            key: RetentionKey::Claim {
                tenant: "租户".into(),
                evidence_id: "e".into(),
                claim_id: "c".into(),
            },
            value: ClaimValue {
                claim_system_from: 3,
                eligible_for_expiry: true,
            },
        },
        RetentionRecord::Chunk {
            key: RetentionKey::Chunk {
                tenant: "租户".into(),
                artifact_id: "a".into(),
                chunk_id: "c".into(),
            },
            value: ChunkValue {
                chunk_version: 1,
                chunk_system_from: 2,
            },
        },
        RetentionRecord::Evidence {
            key: RetentionKey::Evidence {
                tenant: "租户".into(),
                artifact_id: "a".into(),
                evidence_id: "e".into(),
            },
            value: EvidenceValue {
                artifact_version: 1,
                artifact_system_from: 1,
                evidence_system_from: 3,
            },
        },
    ]
}

fn source(memory: &SharedMemoryBudget, records: Vec<RetentionRecord>, mode: Mode) -> Arc<Source> {
    Arc::new(Source {
        binding: RetentionAuthorityBinding {
            head: 3,
            source_digest: Digest::blake3(b"source"),
        },
        other: RetentionAuthorityBinding {
            head: 4,
            source_digest: Digest::blake3(b"changed"),
        },
        drifted: AtomicBool::new(false),
        memory: memory.clone(),
        records,
        calls: std::array::from_fn(|_| AtomicUsize::new(0)),
        mode,
    })
}

#[test]
fn fused_profile_matches_each_legacy_shape_and_retains_pin_until_last_table_view() {
    for input in [records(), Vec::new()] {
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let source = source(&memory, input, Mode::Normal);
        let pin = Arc::downgrade(&source);
        let profiled =
            profile_retention_generation_source(source.clone(), &memory, Deadline::unbounded())
                .unwrap();
        assert_eq!(profiled.authority, source.binding);
        assert_eq!(source.calls[4].load(Ordering::Relaxed), 1);
        for table in [
            &profiled.tables.schedule,
            &profiled.tables.chunk,
            &profiled.tables.evidence,
            &profiled.tables.claim,
        ] {
            let legacy = profile_external_retention_source(
                table.shape().table,
                3,
                table.records().clone(),
                Deadline::unbounded(),
            )
            .unwrap();
            assert_eq!(legacy.shape(), table.shape());
        }
        assert!(
            source.calls[..4]
                .iter()
                .all(|n| n.load(Ordering::Relaxed) == 1)
        );
        let last = profiled.tables.schedule.records().clone();
        drop(profiled);
        drop(source);
        assert!(memory.usage().used > 0);
        assert!(pin.upgrade().is_some());
        drop(last);
        assert!(pin.upgrade().is_none());
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn source_profile_rejects_foreign_parent_expired_and_low_memory_before_scanning() {
    for case in 0..3 {
        let memory = SharedMemoryBudget::new(if case == 2 { 8192 } else { 1024 * 1024 });
        let own = SharedMemoryBudget::new(1024 * 1024);
        let source = source(
            if case == 0 { &own } else { &memory },
            records(),
            Mode::Normal,
        );
        let deadline = if case == 1 {
            Deadline::after(Duration::ZERO)
        } else {
            Deadline::unbounded()
        };
        assert!(profile_retention_generation_source(source.clone(), &memory, deadline).is_err());
        assert_eq!(source.calls[4].load(Ordering::Relaxed), 0);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn source_profile_binding_drift_future_invalid_record_and_errors_release_memory() {
    for case in 0..4 {
        let memory = SharedMemoryBudget::new(1024 * 1024);
        let mut input = records();
        if case == 2
            && let RetentionRecord::Claim { value, .. } = &mut input[1]
        {
            value.claim_system_from = 4;
        }
        if case == 3 {
            let wrong_key = input[1].key().clone();
            if let RetentionRecord::Schedule { key, .. } = &mut input[0] {
                *key = wrong_key;
            }
        }
        let mode = match case {
            0 => Mode::Drift,
            1 => Mode::Error,
            _ => Mode::Normal,
        };
        let source = source(&memory, input, mode);
        let error = profile_retention_generation_source(source, &memory, Deadline::unbounded())
            .unwrap_err();
        if case == 1 {
            assert_eq!(error.code, "TEST_SOURCE");
        }
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn table_views_preserve_stop_error_and_reject_changed_identity_and_wrong_table() {
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let mut input = records();
    input.extend(records());
    let source = source(&memory, input, Mode::Normal);
    let profile =
        profile_retention_generation_source(source.clone(), &memory, Deadline::unbounded())
            .unwrap();
    let view = profile.tables.schedule.records();
    let mut seen = 0;
    view.scan(Deadline::unbounded(), &mut |_| {
        seen += 1;
        Ok(false)
    })
    .unwrap();
    assert_eq!(seen, 1);
    let error = view
        .scan(Deadline::unbounded(), &mut |_| {
            Err(StableError::new("TEST_SINK", "unchanged"))
        })
        .unwrap_err();
    assert_eq!(error.code, "TEST_SINK");
    source.drifted.store(true, Ordering::Relaxed);
    let before = source.calls[0].load(Ordering::Relaxed);
    assert!(
        view.scan(Deadline::unbounded(), &mut |_| panic!(
            "identity rejection before scan"
        ))
        .is_err()
    );
    assert_eq!(source.calls[0].load(Ordering::Relaxed), before);
    drop(profile);
    let source = self::source(&memory, records(), Mode::WrongTable);
    let profile =
        profile_retention_generation_source(source, &memory, Deadline::unbounded()).unwrap();
    assert!(
        profile
            .tables
            .chunk
            .records()
            .scan(Deadline::unbounded(), &mut |_| panic!(
                "wrong table must not reach sink"
            ))
            .is_err()
    );
    drop(profile);
    assert_eq!(memory.usage().used, 0);
}
