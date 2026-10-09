use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::*;
use crate::{RetentionKey, ScheduleValue};
use cognivium_common::{Digest, StableError};

#[derive(Debug)]
struct DefaultSource {
    binding: RetentionAuthorityBinding,
    memory: SharedMemoryBudget,
    calls: AtomicUsize,
}

impl RetentionGenerationSource for DefaultSource {
    fn authority(&self) -> &RetentionAuthorityBinding {
        &self.binding
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.memory.shares_account(memory)
    }
    fn scan_table(
        &self,
        table: RetentionTable,
        _: Deadline,
        sink: &mut RetentionExternalRecordSink<'_>,
    ) -> Result<()> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if table == RetentionTable::Schedule {
            sink(RetentionRecord::Schedule {
                key: RetentionKey::Schedule {
                    tenant: "t".into(),
                    retention_until: 7,
                    artifact_id: "a".into(),
                },
                value: ScheduleValue {
                    artifact_version: 1,
                    artifact_system_from: 1,
                    retention_class: "standard".into(),
                    legal_hold: false,
                },
            })?;
        }
        Ok(())
    }
}

#[test]
fn default_replay_preflight_checks_deadline_without_starting_a_scan() {
    let source = DefaultSource {
        binding: RetentionAuthorityBinding {
            head: 1,
            source_digest: Digest::blake3(b"source"),
        },
        memory: SharedMemoryBudget::new(1024),
        calls: AtomicUsize::new(0),
    };
    source.preflight_replay(Deadline::unbounded()).unwrap();
    assert_eq!(
        source
            .preflight_replay(Deadline::after(Duration::ZERO))
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(source.calls.load(Ordering::Relaxed), 0);
}

#[test]
fn generation_source_default_scan_obeys_global_stop_error_and_expiry() {
    for case in 0..4 {
        let source = DefaultSource {
            binding: RetentionAuthorityBinding {
                head: 1,
                source_digest: Digest::blake3(b"source"),
            },
            memory: SharedMemoryBudget::new(1024),
            calls: AtomicUsize::new(0),
        };
        let deadline = if case == 3 {
            Deadline::after(Duration::ZERO)
        } else {
            Deadline::unbounded()
        };
        let result = source.scan_all(deadline, &mut |_| {
            if case == 2 {
                Err(StableError::new("TEST_SINK", "original"))
            } else {
                Ok(case == 0)
            }
        });
        match case {
            0 => {
                result.unwrap();
                assert_eq!(source.calls.load(Ordering::Relaxed), 4);
            }
            1 => {
                result.unwrap();
                assert_eq!(source.calls.load(Ordering::Relaxed), 1);
            }
            2 => {
                assert_eq!(result.unwrap_err().code, "TEST_SINK");
                assert_eq!(source.calls.load(Ordering::Relaxed), 1);
            }
            _ => {
                assert_eq!(result.unwrap_err().code, "DEADLINE_EXCEEDED");
                assert_eq!(source.calls.load(Ordering::Relaxed), 0);
            }
        }
    }
}
