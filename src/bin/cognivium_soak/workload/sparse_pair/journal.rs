//! A receipt becomes authoritative only after its entire frame is synced.
//! Source/model/build binding is a separate admission layer, not inferred here.
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use serde::Serialize;

use super::policy::{ACCEPTANCE_POLICY, AcceptancePolicy};
use super::record::ArmReceipt;
use crate::paired_samples::{Mode, PairLedger, PairPlan};

const MAX_FRAME_BYTES: usize = 128 * 1024;
const MAX_SERIES_BYTES: usize = 16 * 1024 * 1024;

pub(super) trait DurableSink: Write {
    fn sync(&mut self) -> io::Result<()>;
}

impl DurableSink for File {
    fn sync(&mut self) -> io::Result<()> {
        self.sync_all()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum JournalError {
    Identity,
    Protocol,
    FrameLimit,
    SeriesLimit,
    Io,
    Closed,
}

#[derive(Debug, Serialize)]
pub(super) struct Summary {
    pub kind: &'static str,
    pub schema_version: u16,
    pub series_identity: [u8; 32],
    pub expected_arms: u16,
    pub recorded_arms: u16,
    pub failed_arms: u16,
    pub functional_failed_arms: u16,
    /// Includes missing/zero timing, not just observed wall overruns.
    pub wall_failed_arms: u16,
    pub acceptance_policy: AcceptancePolicy,
    pub complete: bool,
    pub all_passed: bool,
    pub production_certified: bool,
}

pub(super) struct Journal<W: DurableSink> {
    sink: W,
    ledger: PairLedger,
    plan: PairPlan,
    identity: [u8; 32],
    config_digests: [[u8; 32]; 2],
    bytes: usize,
    closed: bool,
    functional_failed_arms: u16,
    wall_failed_arms: u16,
}

impl Journal<File> {
    pub fn create_bound(
        path: &Path,
        plan: PairPlan,
        config_digests: [[u8; 32]; 2],
        provenance: &impl Serialize,
    ) -> Result<Self, JournalError> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-sparse-series-provenance-v1\0");
        hasher.update(&encode(provenance)?);
        let identity = *hasher.finalize().as_bytes();
        let mut journal = Self::create(path, plan, identity, config_digests)?;
        #[derive(Serialize)]
        struct Frame<'a, T> {
            kind: &'static str,
            schema_version: u16,
            series_identity: [u8; 32],
            definition: &'a T,
        }
        journal.write(&Frame {
            kind: "provenance",
            schema_version: 1,
            series_identity: identity,
            definition: provenance,
        })?;
        Ok(journal)
    }

    pub fn create(
        path: &Path,
        plan: PairPlan,
        identity: [u8; 32],
        config_digests: [[u8; 32]; 2],
    ) -> Result<Self, JournalError> {
        validate_identity(identity, config_digests)?;
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .map_err(|_| JournalError::Io)?;
        // Durability of file contents alone does not publish its directory entry.
        File::open(path.parent().ok_or(JournalError::Io)?)
            .and_then(|parent| parent.sync_all())
            .map_err(|_| JournalError::Io)?;
        Self::new(file, plan, identity, config_digests)
    }
}

impl<W: DurableSink> Journal<W> {
    pub fn new(
        sink: W,
        plan: PairPlan,
        identity: [u8; 32],
        config_digests: [[u8; 32]; 2],
    ) -> Result<Self, JournalError> {
        validate_identity(identity, config_digests)?;
        let mut value = Self {
            sink,
            ledger: PairLedger::new(plan, identity),
            plan,
            identity,
            config_digests,
            bytes: 0,
            closed: false,
            functional_failed_arms: 0,
            wall_failed_arms: 0,
        };
        value.write(&serde_json::json!({
            "kind": "receipt_journal", "schema_version": 1,
            "series_identity": identity, "config_digests": config_digests,
            "mode": match plan.mode() { Mode::Pilot => "pilot", Mode::Formal => "formal" },
            "pairs": plan.count(), "production_certified": false,
            "acceptance_policy": ACCEPTANCE_POLICY,
        }))?;
        Ok(value)
    }

    pub fn record(&mut self, receipt: &ArmReceipt) -> Result<(), JournalError> {
        if self.closed {
            return Err(JournalError::Closed);
        }
        let sample = receipt.sample().map_err(|_| {
            self.closed = true;
            JournalError::Identity
        })?;
        if receipt.sparse_config_digest != self.config_digests[sample.arm.index()]
            || receipt.runtime_config_digest == [0; 32]
            || receipt.pair_identity == [0; 32]
        {
            self.closed = true;
            return Err(JournalError::Identity);
        }
        // Admit against a copy: duplicate/mixed/out-of-order frames never reach disk.
        let mut next = self.ledger.clone();
        if next.record(sample).is_err() {
            self.closed = true;
            return Err(JournalError::Protocol);
        }
        let functional_failed = self
            .functional_failed_arms
            .checked_add(u16::from(!receipt.functional_passed()))
            .ok_or(JournalError::SeriesLimit)?;
        let wall_failed = self
            .wall_failed_arms
            .checked_add(u16::from(!receipt.wall_passed()))
            .ok_or(JournalError::SeriesLimit)?;
        #[derive(Serialize)]
        struct Frame<'a> {
            kind: &'static str,
            schema_version: u16,
            receipt: &'a ArmReceipt,
        }
        self.write(&Frame {
            kind: "arm",
            schema_version: 1,
            receipt,
        })?;
        self.ledger = next;
        self.functional_failed_arms = functional_failed;
        self.wall_failed_arms = wall_failed;
        Ok(())
    }

    pub fn finish(&mut self) -> Result<Summary, JournalError> {
        if self.closed {
            return Err(JournalError::Closed);
        }
        let summary = Summary {
            kind: "summary",
            schema_version: 1,
            series_identity: self.identity,
            expected_arms: self.plan.count() * 2,
            recorded_arms: self.ledger.accepted(),
            failed_arms: self.ledger.failed(),
            functional_failed_arms: self.functional_failed_arms,
            wall_failed_arms: self.wall_failed_arms,
            acceptance_policy: ACCEPTANCE_POLICY,
            complete: self.ledger.accepted() == self.plan.count() * 2,
            all_passed: self.ledger.finish().is_ok(),
            production_certified: false,
        };
        self.write(&summary)?;
        self.closed = true;
        Ok(summary)
    }

    pub fn recorded(&self) -> u16 {
        self.ledger.accepted()
    }

    pub fn plan(&self) -> PairPlan {
        self.plan
    }

    pub fn identity(&self) -> [u8; 32] {
        self.identity
    }

    fn write(&mut self, value: &impl Serialize) -> Result<(), JournalError> {
        let result = self.write_inner(value);
        if result.is_err() {
            self.closed = true;
        }
        result
    }

    fn write_inner(&mut self, value: &impl Serialize) -> Result<(), JournalError> {
        let frame = encode(value)?;
        let next = self
            .bytes
            .checked_add(frame.len())
            .filter(|&bytes| bytes <= MAX_SERIES_BYTES)
            .ok_or(JournalError::SeriesLimit)?;
        self.sink
            .write_all(&frame)
            .and_then(|()| self.sink.flush())
            .and_then(|()| self.sink.sync())
            .map_err(|_| JournalError::Io)?;
        self.bytes = next;
        Ok(())
    }
}

fn validate_identity(identity: [u8; 32], configs: [[u8; 32]; 2]) -> Result<(), JournalError> {
    if identity == [0; 32] || configs.contains(&[0; 32]) || configs[0] == configs[1] {
        return Err(JournalError::Identity);
    }
    Ok(())
}

pub(super) fn encode(value: &impl Serialize) -> Result<Vec<u8>, JournalError> {
    struct Limited(Vec<u8>);
    impl Write for Limited {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if bytes.len() > (MAX_FRAME_BYTES - 1).saturating_sub(self.0.len()) {
                return Err(io::Error::other("receipt frame limit"));
            }
            self.0.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut output = Limited(Vec::with_capacity(4096));
    serde_json::to_writer(&mut output, value).map_err(|_| JournalError::FrameLimit)?;
    output.0.push(b'\n');
    Ok(output.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::paired_samples::{Arm, Sample};

    #[test]
    fn provenance_is_bound_and_synced_before_any_sample() {
        let root = tempfile::tempdir().unwrap();
        let plan = PairPlan::parse("pilot", "1").unwrap();
        let first = serde_json::json!({"source":"a","model":"pinned"});
        let second = serde_json::json!({"source":"b","model":"pinned"});
        let one = Journal::create_bound(
            &root.path().join("one.jsonl"),
            plan,
            [[2; 32], [3; 32]],
            &first,
        )
        .unwrap();
        let two = Journal::create_bound(
            &root.path().join("two.jsonl"),
            plan,
            [[2; 32], [3; 32]],
            &second,
        )
        .unwrap();
        assert_ne!(one.identity(), two.identity());
        assert_eq!(one.recorded(), 0);
        let data = std::fs::read_to_string(root.path().join("one.jsonl")).unwrap();
        let frames: Vec<serde_json::Value> = data
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[1]["kind"], "provenance");
        assert_eq!(frames[1]["definition"], first);
        assert_eq!(frames[0]["series_identity"], frames[1]["series_identity"]);
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-sparse-series-provenance-v1\0");
        hasher.update(&encode(&first).unwrap());
        assert_eq!(one.identity(), *hasher.finalize().as_bytes());
    }

    #[derive(Default)]
    struct FaultSink {
        bytes: Vec<u8>,
        fail_write: bool,
        fail_flush: bool,
        fail_sync: bool,
    }
    impl Write for FaultSink {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.fail_write {
                self.bytes.extend_from_slice(&bytes[..bytes.len().min(7)]);
                return Err(io::Error::other("injected partial write"));
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            if self.fail_flush {
                Err(io::Error::other("injected flush"))
            } else {
                Ok(())
            }
        }
    }
    impl DurableSink for FaultSink {
        fn sync(&mut self) -> io::Result<()> {
            if self.fail_sync {
                Err(io::Error::other("injected sync"))
            } else {
                Ok(())
            }
        }
    }
    fn journal() -> Journal<FaultSink> {
        Journal::new(
            FaultSink::default(),
            PairPlan::parse("pilot", "1").unwrap(),
            [1; 32],
            [[2; 32], [3; 32]],
        )
        .unwrap()
    }
    fn receipt(arm: Arm) -> ArmReceipt {
        ArmReceipt::new(
            Sample {
                pair: 0,
                arm,
                series_identity: [1; 32],
                pair_identity: [4; 32],
                passed: true,
            },
            if arm == Arm::Disabled {
                [2; 32]
            } else {
                [3; 32]
            },
            [5; 32],
        )
    }

    #[test]
    fn write_flush_and_sync_failure_never_advance_and_poison_the_journal() {
        for fault in 0..3 {
            let mut journal = journal();
            journal.sink.fail_write = fault == 0;
            journal.sink.fail_flush = fault == 1;
            journal.sink.fail_sync = fault == 2;
            assert_eq!(
                journal.record(&receipt(Arm::Disabled)),
                Err(JournalError::Io)
            );
            assert_eq!(journal.recorded(), 0);
            assert!(matches!(journal.finish(), Err(JournalError::Closed)));
            assert_eq!(
                journal.record(&receipt(Arm::Reuse)),
                Err(JournalError::Closed)
            );
        }
    }

    #[test]
    fn failed_first_arm_does_not_prevent_second_or_become_success() {
        let mut journal = journal();
        journal.record(&receipt(Arm::Disabled)).unwrap();
        journal.record(&receipt(Arm::Reuse)).unwrap();
        let summary = journal.finish().unwrap();
        assert!(summary.complete);
        assert!(!summary.all_passed && !summary.production_certified);
        assert_eq!(summary.failed_arms, 2); // Missing observations, despite input Sample.passed=true.
        assert_eq!(summary.recorded_arms, 2);
        assert!(matches!(journal.finish(), Err(JournalError::Closed)));
    }

    #[test]
    fn incomplete_duplicate_order_and_mixed_identity_cannot_complete() {
        let mut empty = journal();
        let summary = empty.finish().unwrap();
        assert!(!summary.complete && !summary.all_passed);
        for mutation in 0..5 {
            let mut journal = journal();
            let mut first = receipt(Arm::Disabled);
            match mutation {
                0 => first.series_identity = [9; 32],
                1 => first.sparse_config_digest = [9; 32],
                2 => first.runtime_config_digest = [0; 32],
                3 => first.arm = Arm::Reuse.name(),
                _ => first.pair = 1,
            }
            assert!(journal.record(&first).is_err());
            assert_eq!(journal.recorded(), 0);
            assert!(journal.finish().is_err());
        }
        let mut duplicate = journal();
        duplicate.record(&receipt(Arm::Disabled)).unwrap();
        assert!(duplicate.record(&receipt(Arm::Disabled)).is_err());
        assert_eq!(duplicate.recorded(), 1);
        let mut mixed = journal();
        mixed.record(&receipt(Arm::Disabled)).unwrap();
        let mut second = receipt(Arm::Reuse);
        second.pair_identity = [9; 32];
        assert!(mixed.record(&second).is_err());
        assert_eq!(mixed.recorded(), 1);
    }

    #[test]
    fn frame_and_series_bounds_are_enforced_before_sink_writes() {
        let mut journal = journal();
        let bytes = journal.sink.bytes.len();
        assert_eq!(
            journal.write(&"x".repeat(MAX_FRAME_BYTES)),
            Err(JournalError::FrameLimit)
        );
        assert_eq!(journal.sink.bytes.len(), bytes);
        let mut journal = self::journal();
        journal.bytes = MAX_SERIES_BYTES;
        let bytes = journal.sink.bytes.len();
        assert_eq!(
            journal.record(&receipt(Arm::Disabled)),
            Err(JournalError::SeriesLimit)
        );
        assert_eq!(journal.sink.bytes.len(), bytes);
        assert_eq!(journal.recorded(), 0);
    }

    #[test]
    fn file_is_private_create_new_and_readable_as_complete_json_lines() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("receipts.jsonl");
        let plan = PairPlan::parse("pilot", "1").unwrap();
        let mut journal = Journal::create(&path, plan, [1; 32], [[2; 32], [3; 32]]).unwrap();
        assert!(Journal::create(&path, plan, [1; 32], [[2; 32], [3; 32]]).is_err());
        journal.record(&receipt(Arm::Disabled)).unwrap();
        journal.record(&receipt(Arm::Reuse)).unwrap();
        journal.finish().unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let lines = std::fs::read_to_string(path).unwrap();
        assert_eq!(lines.lines().count(), 4);
        for line in lines.lines() {
            serde_json::from_str::<serde_json::Value>(line).unwrap();
        }
    }
}
