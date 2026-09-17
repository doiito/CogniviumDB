//! Reusable six-arm execution kernel for physical-media replication benchmarks.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use cognivium_common::{Result, StableError};
use cognivium_replication_api::{PackageWriter, ReplicationBatch, ReplicationPage};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};
use cognivium_testkit::benchmark::{
    current_thread_schedstat, process_io_counters, thread_schedstat_delta,
};

use crate::{
    DownloadFaultController, DownloadFaultPoint, DownloadObserver, DownloadStage,
    DownloadStageEvent, FaultAction, LocalPackageStore, LocalReplicationConfig,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum HddArm {
    FinalSync,
    Resumable,
    Resume25,
    Resume50,
    Resume75,
    ResumeUnledgeredTail,
}

impl HddArm {
    pub const ALL: [Self; 6] = [
        Self::FinalSync,
        Self::Resumable,
        Self::Resume25,
        Self::Resume50,
        Self::Resume75,
        Self::ResumeUnledgeredTail,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Self::FinalSync => "final_sync",
            Self::Resumable => "resumable",
            Self::Resume25 => "resume_25",
            Self::Resume50 => "resume_50",
            Self::Resume75 => "resume_75",
            Self::ResumeUnledgeredTail => "resume_unledgered_tail",
        }
    }

    pub const fn split_numerator(self) -> Option<usize> {
        match self {
            Self::Resume25 => Some(1),
            Self::Resume50 | Self::ResumeUnledgeredTail => Some(2),
            Self::Resume75 => Some(3),
            Self::FinalSync | Self::Resumable => None,
        }
    }
}

pub trait HddArmHooks {
    fn before_arm(&mut self, _root: &Path, _batch: &ReplicationBatch) -> Result<()> {
        Ok(())
    }

    fn before_recovery(
        &mut self,
        _root: &Path,
        _batch: &ReplicationBatch,
        _verified_pages: u32,
    ) -> Result<()> {
        Ok(())
    }

    fn before_verify(
        &mut self,
        _root: &Path,
        _store: &LocalPackageStore,
        _batch: &ReplicationBatch,
    ) -> Result<()> {
        Ok(())
    }

    fn after_arm(&mut self, _root: &Path, _batch: &ReplicationBatch) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug, Default)]
pub struct NoopHddArmHooks;

impl HddArmHooks for NoopHddArmHooks {}

#[derive(Debug, Clone)]
pub struct HddArmReceipt {
    pub total_ns: u64,
    pub verify_ns: u64,
    pub thread_cpu_ns: u64,
    pub thread_run_delay_ns: u64,
    pub thread_timeslices: u64,
    pub process_read_bytes: u64,
    pub process_write_bytes: u64,
    pub recovery_open_ns: Option<u64>,
    pub recovery_verified_pages: Option<u32>,
    pub retransmitted_encoded_bytes: u64,
    pub stage_events: BTreeMap<DownloadStage, Vec<DownloadStageEvent>>,
}

impl HddArmReceipt {
    pub fn durability_sync_ns(&self) -> u64 {
        [
            DownloadStage::PayloadSync,
            DownloadStage::LedgerSync,
            DownloadStage::FinalPayloadSync,
            DownloadStage::StageDirectorySync,
            DownloadStage::PackagesDirectorySync,
            DownloadStage::DownloadsDirectorySync,
        ]
        .iter()
        .filter_map(|stage| self.stage_events.get(stage))
        .flatten()
        .filter(|event| event.success)
        .fold(0_u64, |total, event| {
            total.saturating_add(event.elapsed_nanos)
        })
    }
}

#[derive(Debug, Default)]
struct EventCollector(Mutex<BTreeMap<DownloadStage, Vec<DownloadStageEvent>>>);

impl DownloadObserver for EventCollector {
    fn record(&self, event: DownloadStageEvent) {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(event.stage)
            .or_default()
            .push(event);
    }
}

pub fn run_hdd_arm(
    workspace: &Path,
    batch: &ReplicationBatch,
    arm: HddArm,
    materialize: &mut dyn FnMut(&ReplicationPage) -> Result<Vec<u8>>,
    hooks: &mut dyn HddArmHooks,
) -> Result<HddArmReceipt> {
    let root = workspace.join(format!("{}-{}", arm.name(), uuid::Uuid::now_v7()));
    fs::create_dir(&root).map_err(io_error)?;
    let result = run_in_root(&root, batch, arm, materialize, hooks);
    if result.is_ok() {
        fs::remove_dir_all(&root).map_err(io_error)?;
    }
    result
}

fn run_in_root(
    root: &Path,
    batch: &ReplicationBatch,
    arm: HddArm,
    materialize: &mut dyn FnMut(&ReplicationPage) -> Result<Vec<u8>>,
    hooks: &mut dyn HddArmHooks,
) -> Result<HddArmReceipt> {
    let store = LocalPackageStore::open(
        root,
        DeviceIoGovernor::new(IoGovernorConfig::default())?,
        LocalReplicationConfig::default(),
    )?;
    let observer = Arc::new(EventCollector::default());
    hooks.before_arm(root, batch)?;
    let process_before = process_io_counters()
        .ok_or_else(|| platform("Linux process I/O counters are unavailable"))?;
    let sched_before = current_thread_schedstat().map_err(platform)?;
    let started = Instant::now();
    let mut excluded_ns = 0_u64;
    let mut recovery_open_ns = None;
    let mut recovery_verified_pages = None;
    let mut retransmitted_encoded_bytes = 0_u64;
    match arm {
        HddArm::FinalSync => {
            let mut writer = store.begin_observed(batch, observer.clone())?;
            write_range(writer.as_mut(), batch, materialize, 0, batch.pages.len())?;
            writer.finish()?;
        }
        HddArm::Resumable => {
            let mut writer = store.begin_resumable_observed(batch, observer.clone())?;
            write_range(&mut writer, batch, materialize, 0, batch.pages.len())?;
            Box::new(writer).finish()?;
        }
        HddArm::Resume25 | HddArm::Resume50 | HddArm::Resume75 => {
            let split = recovery_split(batch.pages.len(), arm.split_numerator().unwrap())?;
            let mut writer = store.begin_resumable_observed(batch, observer.clone())?;
            write_range(&mut writer, batch, materialize, 0, split)?;
            drop(writer);
            excluded_ns = excluded_ns.saturating_add(measure_hook(|| {
                hooks.before_recovery(root, batch, u32::try_from(split).map_err(limit)?)
            })?);
            let recovery_started = Instant::now();
            let mut writer = store.begin_resumable_observed(batch, observer.clone())?;
            recovery_open_ns = Some(nanos(recovery_started));
            require_verified_pages(writer.verified_pages(), split)?;
            recovery_verified_pages = Some(writer.verified_pages());
            write_range(&mut writer, batch, materialize, split, batch.pages.len())?;
            Box::new(writer).finish()?;
        }
        HddArm::ResumeUnledgeredTail => {
            let split = recovery_split(batch.pages.len(), 2)?;
            let mut writer = store.begin_resumable_observed(batch, observer.clone())?;
            write_range(&mut writer, batch, materialize, 0, split)?;
            drop(writer);

            let controller = DownloadFaultController::default();
            controller
                .arm(DownloadFaultPoint::PagePayloadSynced, 1, FaultAction::Error)
                .map_err(io_error)?;
            let mut writer = store.begin_resumable_observed_with_faults(
                batch,
                observer.clone(),
                controller.clone(),
            )?;
            require_verified_pages(writer.verified_pages(), split)?;
            let descriptor = &batch.pages[split];
            let bytes = materialize(descriptor)?;
            validate_materialized(descriptor, &bytes)?;
            let error = writer.write_page(descriptor, &bytes).unwrap_err();
            if error.code != "INJECTED_IO_ERROR" || !controller.was_triggered() {
                return Err(corrupt(
                    "unledgered-tail fault did not fire at the exact boundary",
                ));
            }
            retransmitted_encoded_bytes = u64::from(descriptor.encoded_bytes);
            drop(writer);

            excluded_ns = excluded_ns.saturating_add(measure_hook(|| {
                hooks.before_recovery(root, batch, u32::try_from(split).map_err(limit)?)
            })?);
            let recovery_started = Instant::now();
            let mut writer = store.begin_resumable_observed(batch, observer.clone())?;
            recovery_open_ns = Some(nanos(recovery_started));
            require_verified_pages(writer.verified_pages(), split)?;
            recovery_verified_pages = Some(writer.verified_pages());
            write_range(&mut writer, batch, materialize, split, batch.pages.len())?;
            Box::new(writer).finish()?;
        }
    }
    let total_ns = nanos(started).saturating_sub(excluded_ns);
    let sched_after = current_thread_schedstat().map_err(platform)?;
    let schedstat = thread_schedstat_delta(sched_before, sched_after).map_err(platform)?;
    let process_after = process_io_counters()
        .ok_or_else(|| platform("Linux process I/O counters are unavailable"))?;
    let process_read_bytes = process_after.storage_bytes[0]
        .checked_sub(process_before.storage_bytes[0])
        .ok_or_else(|| platform("Linux process read bytes regressed"))?;
    let process_write_bytes = process_after.storage_bytes[1]
        .checked_sub(process_before.storage_bytes[1])
        .ok_or_else(|| platform("Linux process write bytes regressed"))?;
    hooks.before_verify(root, &store, batch)?;
    let verify_started = Instant::now();
    if store.verify(&batch.package_digest)? != *batch {
        return Err(corrupt(
            "published package differs from the benchmark manifest",
        ));
    }
    let verify_ns = nanos(verify_started);
    hooks.after_arm(root, batch)?;
    let stage_events = observer
        .0
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    Ok(HddArmReceipt {
        total_ns,
        verify_ns,
        thread_cpu_ns: schedstat.execution_ns,
        thread_run_delay_ns: schedstat.run_delay_ns,
        thread_timeslices: schedstat.timeslices,
        process_read_bytes,
        process_write_bytes,
        recovery_open_ns,
        recovery_verified_pages,
        retransmitted_encoded_bytes,
        stage_events,
    })
}

fn write_range(
    writer: &mut dyn PackageWriter,
    batch: &ReplicationBatch,
    materialize: &mut dyn FnMut(&ReplicationPage) -> Result<Vec<u8>>,
    start: usize,
    end: usize,
) -> Result<()> {
    for descriptor in &batch.pages[start..end] {
        let bytes = materialize(descriptor)?;
        validate_materialized(descriptor, &bytes)?;
        writer.write_page(descriptor, &bytes)?;
    }
    Ok(())
}

fn validate_materialized(descriptor: &ReplicationPage, bytes: &[u8]) -> Result<()> {
    if bytes.len() != descriptor.encoded_bytes as usize {
        return Err(corrupt(
            "materialized page length differs from its descriptor",
        ));
    }
    Ok(())
}

fn recovery_split(page_count: usize, numerator: usize) -> Result<usize> {
    if page_count < 2 || !(1..=3).contains(&numerator) {
        return Err(limit(
            "recovery split requires at least two pages and a valid quartile",
        ));
    }
    Ok(page_count
        .checked_mul(numerator)
        .ok_or_else(|| limit("recovery split overflows"))?
        .div_ceil(4)
        .clamp(1, page_count - 1))
}

fn require_verified_pages(actual: u32, expected: usize) -> Result<()> {
    if usize::try_from(actual).ok() != Some(expected) {
        return Err(corrupt("reopened verified page prefix differs"));
    }
    Ok(())
}

fn measure_hook(operation: impl FnOnce() -> Result<()>) -> Result<u64> {
    let started = Instant::now();
    operation()?;
    Ok(nanos(started))
}

fn nanos(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn io_error(error: std::io::Error) -> StableError {
    StableError::new("HDD_BENCHMARK_IO", error.to_string())
}

fn platform(error: impl ToString) -> StableError {
    StableError::new("HDD_BENCHMARK_PLATFORM", error.to_string())
}

fn corrupt(message: &str) -> StableError {
    StableError::new("HDD_BENCHMARK_CORRUPT", message)
}

fn limit(error: impl ToString) -> StableError {
    StableError::new("HDD_BENCHMARK_LIMIT", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::Digest;
    use cognivium_replication_api::{
        LineageId, REPLICATION_FORMAT_VERSION, ReplicationCodec, SourceId,
    };

    use crate::{ReplicationRecord, encode_raw_page};

    #[derive(Debug, Default)]
    struct CountingHooks {
        before_arm: usize,
        before_recovery: usize,
        before_verify: usize,
        after_arm: usize,
        fail_before_verify: bool,
    }

    impl HddArmHooks for CountingHooks {
        fn before_arm(&mut self, _root: &Path, _batch: &ReplicationBatch) -> Result<()> {
            self.before_arm += 1;
            Ok(())
        }

        fn before_recovery(
            &mut self,
            _root: &Path,
            _batch: &ReplicationBatch,
            _verified_pages: u32,
        ) -> Result<()> {
            self.before_recovery += 1;
            Ok(())
        }

        fn before_verify(
            &mut self,
            _root: &Path,
            _store: &LocalPackageStore,
            _batch: &ReplicationBatch,
        ) -> Result<()> {
            self.before_verify += 1;
            if self.fail_before_verify {
                Err(StableError::new("HOOK_REJECTED", "injected hook rejection"))
            } else {
                Ok(())
            }
        }

        fn after_arm(&mut self, _root: &Path, _batch: &ReplicationBatch) -> Result<()> {
            self.after_arm += 1;
            Ok(())
        }
    }

    #[test]
    fn all_six_arms_share_one_kernel_and_preserve_recovery_semantics() {
        let directory = tempfile::tempdir().unwrap();
        let (batch, pages) = fixture();
        let mut hooks = CountingHooks::default();
        for arm in HddArm::ALL {
            let receipt = run_hdd_arm(
                directory.path(),
                &batch,
                arm,
                &mut |descriptor| Ok(pages[descriptor.ordinal as usize].clone()),
                &mut hooks,
            )
            .unwrap();
            assert!(receipt.total_ns > 0);
            assert!(receipt.verify_ns > 0);
            assert!(receipt.durability_sync_ns() > 0);
            let recovery = !matches!(arm, HddArm::FinalSync | HddArm::Resumable);
            assert_eq!(receipt.recovery_open_ns.is_some(), recovery);
            assert_eq!(receipt.recovery_verified_pages.is_some(), recovery);
            assert_eq!(
                receipt.retransmitted_encoded_bytes > 0,
                arm == HddArm::ResumeUnledgeredTail
            );
            assert!(!receipt.stage_events.is_empty());
            if arm == HddArm::FinalSync {
                assert!(
                    receipt
                        .stage_events
                        .contains_key(&DownloadStage::FinalPayloadSync)
                );
            }
        }
        assert_eq!(hooks.before_arm, 6);
        assert_eq!(hooks.before_recovery, 4);
        assert_eq!(hooks.before_verify, 6);
        assert_eq!(hooks.after_arm, 6);
        assert!(fs::read_dir(directory.path()).unwrap().next().is_none());
    }

    #[test]
    fn hook_failure_is_propagated_and_keeps_diagnostic_workspace() {
        let directory = tempfile::tempdir().unwrap();
        let (batch, pages) = fixture();
        let mut hooks = CountingHooks {
            fail_before_verify: true,
            ..CountingHooks::default()
        };
        let error = run_hdd_arm(
            directory.path(),
            &batch,
            HddArm::Resumable,
            &mut |descriptor| Ok(pages[descriptor.ordinal as usize].clone()),
            &mut hooks,
        )
        .unwrap_err();
        assert_eq!(error.code, "HOOK_REJECTED");
        assert!(fs::read_dir(directory.path()).unwrap().next().is_some());
        assert_eq!(hooks.after_arm, 0);
    }

    fn fixture() -> (ReplicationBatch, Vec<Vec<u8>>) {
        let mut pages = Vec::new();
        let mut descriptors = Vec::new();
        let mut payload_hasher = blake3::Hasher::new();
        let mut offset = 0_u64;
        for ordinal in 0..4_u32 {
            let commit_seq = u64::from(ordinal) + 1;
            let page = encode_raw_page(&[ReplicationRecord {
                commit_seq,
                payload: vec![ordinal as u8; 1024],
            }])
            .unwrap();
            payload_hasher.update(&page.bytes);
            descriptors.push(ReplicationPage {
                ordinal,
                first_commit_seq: commit_seq,
                last_commit_seq: commit_seq,
                encoded_offset: offset,
                encoded_bytes: u32::try_from(page.bytes.len()).unwrap(),
                decoded_bytes: u32::try_from(page.bytes.len()).unwrap(),
                codec: ReplicationCodec::Raw,
                decoded_crc32: page.decoded_crc32,
            });
            offset += page.bytes.len() as u64;
            pages.push(page.bytes);
        }
        let mut batch = ReplicationBatch {
            format_version: REPLICATION_FORMAT_VERSION,
            lineage_id: LineageId::parse("hdd-benchmark-runner").unwrap(),
            source_id: SourceId::parse("hdd-benchmark-runner-source").unwrap(),
            term: 1,
            seed_digest: Digest::blake3(b"runner-seed"),
            first_commit_seq: 1,
            last_commit_seq: 4,
            record_count: 4,
            previous_package_digest: Digest::blake3(b"runner-anchor"),
            payload_bytes: offset,
            payload_digest: Digest::from_blake3_bytes(*payload_hasher.finalize().as_bytes()),
            pages: descriptors,
            package_digest: Digest::blake3(b"pending"),
        };
        batch.package_digest = batch.canonical_digest();
        batch.validate().unwrap();
        (batch, pages)
    }
}
