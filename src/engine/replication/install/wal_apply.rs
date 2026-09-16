use std::path::Path;

use cognivium_common::{Deadline, SharedMemoryBudget, StableError};
use cognivium_replication_api::PackageSource;
use cognivium_replication_local::{VerifiedPackageReceipt, visit_verified_raw_package};
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_wal::{OpenMode, WalConfig, WalRecoveryMemory};

use crate::error::{Error, Result};
use crate::wal::Wal;

use super::super::replication_error;
use super::plan::FrozenInstallPlan;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct WalApplyReceipt {
    pub(super) start_head: u64,
    pub(super) target_head: u64,
    pub(super) packages: usize,
    pub(super) records: u64,
    pub(super) encoded_bytes: u64,
    pub(super) wal_head: u64,
    pub(super) apply_memory_peak_bytes: usize,
}

#[derive(Debug, Clone, Default)]
pub(super) struct WalApplyOptions {
    #[cfg(feature = "fault-injection")]
    pub(super) faults: Option<cognivium_wal::FaultController>,
}

/// Appends a frozen package plan only to an externally locked private database.
/// The caller owns namespace isolation; this function never publishes a generation.
#[expect(
    clippy::too_many_arguments,
    reason = "capability-style I/O and memory dependencies are intentionally explicit"
)]
pub(super) fn apply_frozen_plan(
    database_dir: &Path,
    source: &dyn PackageSource,
    plan: &FrozenInstallPlan,
    wal_config: WalConfig,
    device_io: DeviceIoGovernor,
    recovery_memory: WalRecoveryMemory,
    options: WalApplyOptions,
    apply_memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<WalApplyReceipt> {
    deadline.check().map_err(replication_error)?;
    let canonical_bytes =
        usize::try_from(plan.summary.maximum_decoded_page_bytes).map_err(|_| {
            Error::InvalidInput(
                "replication decoded page exceeds the installer address space".into(),
            )
        })?;
    let page_bytes = usize::try_from(plan.summary.maximum_encoded_page_bytes).map_err(|_| {
        Error::InvalidInput("replication encoded page exceeds the installer address space".into())
    })?;
    let admitted_bytes = canonical_bytes
        .checked_add(page_bytes)
        .ok_or_else(|| Error::InvalidInput("replication apply memory bound overflows".into()))?;
    // Hold one parent admission across the whole mutation. The private page
    // budget accounts actual reuse without charging the parent twice.
    let _apply_reservation = apply_memory
        .reserve(admitted_bytes)
        .map_err(replication_error)?;
    let page_memory = SharedMemoryBudget::new(page_bytes);
    let mut canonical_buffer = Vec::new();
    canonical_buffer
        .try_reserve_exact(canonical_bytes)
        .map_err(|_| allocation_error("canonical record comparison buffer allocation failed"))?;
    canonical_buffer.resize(canonical_bytes, 0);

    #[cfg(feature = "fault-injection")]
    let mut wal = if let Some(controller) = options.faults {
        Wal::open_with_visitor_faults_and_resources(
            database_dir,
            wal_config,
            OpenMode::Existing,
            controller,
            device_io,
            recovery_memory,
            |_| Ok(()),
        )?
    } else {
        Wal::open_with_visitor_and_resources(
            database_dir,
            wal_config,
            OpenMode::Existing,
            device_io,
            recovery_memory,
            |_| Ok(()),
        )?
    };
    #[cfg(not(feature = "fault-injection"))]
    let mut wal = Wal::open_with_visitor_and_resources(
        database_dir,
        wal_config,
        OpenMode::Existing,
        device_io,
        recovery_memory,
        |_| Ok(()),
    )?;
    #[cfg(not(feature = "fault-injection"))]
    let _ = options;
    let observed_start = wal.snapshot().head;
    if observed_start != plan.summary.start_head {
        return Err(Error::Corruption {
            offset: 0,
            reason: format!(
                "private generation WAL head {observed_start} differs from frozen receiver head {}",
                plan.summary.start_head
            ),
        });
    }

    let mut totals = ApplyTotals::default();
    let mut expected_commit = if plan.batches.is_empty() {
        observed_start
    } else {
        observed_start.checked_add(1).ok_or_else(|| {
            Error::InvalidInput("replication install cannot advance an exhausted WAL head".into())
        })?
    };
    for batch in &plan.batches {
        deadline.check().map_err(replication_error)?;
        let receipt = apply_package(
            &mut wal,
            source,
            batch,
            &page_memory,
            deadline,
            &mut canonical_buffer,
            &mut expected_commit,
        )?;
        totals.add(receipt)?;
    }

    if totals.packages != plan.summary.packages
        || totals.records != plan.summary.records
        || totals.encoded_bytes != plan.summary.encoded_bytes
        || wal.snapshot().head != plan.summary.target_head
        || plan.final_receiver.installed_head != plan.summary.target_head
    {
        return Err(Error::Corruption {
            offset: 0,
            reason: "replication WAL apply receipt differs from the frozen plan".into(),
        });
    }
    wal.sync()?;
    deadline.check().map_err(replication_error)?;
    if page_memory.usage().used != 0 {
        return Err(Error::Corruption {
            offset: 0,
            reason: "replication page memory was not released after WAL apply".into(),
        });
    }
    let wal_head = wal.snapshot().head;
    Ok(WalApplyReceipt {
        start_head: plan.summary.start_head,
        target_head: plan.summary.target_head,
        packages: totals.packages,
        records: totals.records,
        encoded_bytes: totals.encoded_bytes,
        wal_head,
        apply_memory_peak_bytes: apply_memory.usage().peak,
    })
}

fn apply_package(
    wal: &mut Wal,
    source: &dyn PackageSource,
    batch: &cognivium_replication_api::ReplicationBatch,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
    canonical_buffer: &mut [u8],
    expected_commit: &mut u64,
) -> Result<VerifiedPackageReceipt> {
    let mut callback_error = None;
    let result =
        visit_verified_raw_package(source, batch, memory, deadline, |commit_seq, payload| {
            if commit_seq != *expected_commit {
                return Err(StableError::new(
                    "REPLICATION_APPLY_SEQUENCE",
                    "replication page record differs from the frozen WAL sequence",
                ));
            }
            if let Err(error) =
                wal.append_canonical_payload_deferred(commit_seq, payload, canonical_buffer)
            {
                callback_error = Some(error);
                return Err(StableError::new(
                    "REPLICATION_WAL_APPEND",
                    "replication WAL append rejected a verified package record",
                ));
            }
            *expected_commit = expected_commit.checked_add(1).ok_or_else(|| {
                StableError::new(
                    "REPLICATION_APPLY_SEQUENCE",
                    "replication WAL sequence overflows",
                )
            })?;
            Ok(())
        });
    match callback_error {
        Some(error) => Err(error),
        None => result.map_err(replication_error),
    }
}

#[derive(Debug, Default)]
struct ApplyTotals {
    packages: usize,
    records: u64,
    encoded_bytes: u64,
}

impl ApplyTotals {
    fn add(&mut self, receipt: VerifiedPackageReceipt) -> Result<()> {
        self.packages = self.packages.checked_add(1).ok_or_else(apply_overflow)?;
        self.records = self
            .records
            .checked_add(receipt.record_count)
            .ok_or_else(apply_overflow)?;
        self.encoded_bytes = self
            .encoded_bytes
            .checked_add(receipt.encoded_bytes)
            .ok_or_else(apply_overflow)?;
        Ok(())
    }
}

fn apply_overflow() -> Error {
    Error::InvalidInput("replication WAL apply receipt overflows".into())
}

fn allocation_error(message: &str) -> Error {
    Error::Backpressure {
        code: "MEMORY_ALLOCATION_FAILED".into(),
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use cognivium_common::Digest;
    use cognivium_replication_api::{
        LineageId, REPLICATION_FORMAT_VERSION, ReplicationBatch, ReplicationReceiverState,
        ReplicationSeed, SourceId,
    };
    use cognivium_replication_local::{ReplicationRecord, encode_raw_page};
    use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

    use crate::{Database, DatabaseConfig};

    use super::super::plan::{ReplicationInstallConfig, freeze};
    use super::*;

    #[derive(Debug)]
    struct MemorySource {
        batch: ReplicationBatch,
        page: Vec<u8>,
        page_reads: AtomicUsize,
    }

    impl PackageSource for MemorySource {
        fn next_batch(
            &self,
            after_commit_seq: u64,
        ) -> cognivium_common::Result<Option<ReplicationBatch>> {
            Ok((after_commit_seq < self.batch.last_commit_seq).then(|| self.batch.clone()))
        }

        fn read_page(
            &self,
            package: &Digest,
            ordinal: u32,
            output: &mut [u8],
        ) -> cognivium_common::Result<usize> {
            if package != &self.batch.package_digest
                || ordinal != 0
                || output.len() < self.page.len()
            {
                return Err(StableError::new(
                    "TEST_SOURCE",
                    "unexpected package page request",
                ));
            }
            self.page_reads.fetch_add(1, Ordering::Relaxed);
            output[..self.page.len()].copy_from_slice(&self.page);
            Ok(self.page.len())
        }
    }

    #[test]
    fn applies_exact_canonical_records_and_syncs_target_head() {
        let records = fixture_records();
        let target = target_with_first_record(&records);
        let (receiver, source) = package_source(&records[1..], false);
        let plan_memory = SharedMemoryBudget::new(1024 * 1024);
        let plan = freeze(
            &source,
            &receiver,
            3,
            ReplicationInstallConfig::default(),
            &plan_memory,
            deadline(),
        )
        .unwrap();
        let required = usize::try_from(plan.summary.maximum_decoded_page_bytes).unwrap()
            + usize::try_from(plan.summary.maximum_encoded_page_bytes).unwrap();
        let apply_memory = SharedMemoryBudget::new(required);

        let receipt = apply_frozen_plan(
            target.path(),
            &source,
            &plan,
            WalConfig::default(),
            device_io(),
            WalRecoveryMemory::standalone(cognivium_wal::DEFAULT_RECOVERY_MEMORY_HARD_BYTES),
            WalApplyOptions::default(),
            &apply_memory,
            deadline(),
        )
        .unwrap();

        assert_eq!(receipt.start_head, 1);
        assert_eq!(receipt.target_head, 3);
        assert_eq!(receipt.packages, 1);
        assert_eq!(receipt.records, 2);
        assert_eq!(receipt.wal_head, 3);
        assert_eq!(receipt.apply_memory_peak_bytes, required);
        assert_eq!(source.page_reads.load(Ordering::Relaxed), 1);
        assert_eq!(apply_memory.usage().used, 0);
        let installed = crate::wal::verify_database(target.path()).unwrap();
        assert_eq!(installed.len(), 3);
        for (actual, expected) in installed.iter().zip(&records) {
            assert_eq!(
                serde_json::to_vec(actual).unwrap(),
                serde_json::to_vec(expected).unwrap()
            );
        }
    }

    #[test]
    fn rejects_noncanonical_payload_without_advancing_wal() {
        let records = fixture_records();
        let target = target_with_first_record(&records);
        let (receiver, source) = package_source(&records[1..2], true);
        let plan_memory = SharedMemoryBudget::new(1024 * 1024);
        let plan = freeze(
            &source,
            &receiver,
            2,
            ReplicationInstallConfig::default(),
            &plan_memory,
            deadline(),
        )
        .unwrap();
        let apply_memory = SharedMemoryBudget::new(1024 * 1024);
        assert!(matches!(
            apply_frozen_plan(
                target.path(),
                &source,
                &plan,
                WalConfig::default(),
                device_io(),
                WalRecoveryMemory::standalone(cognivium_wal::DEFAULT_RECOVERY_MEMORY_HARD_BYTES),
                WalApplyOptions::default(),
                &apply_memory,
                deadline(),
            ),
            Err(Error::Corruption { .. })
        ));
        assert_eq!(crate::wal::verify_database(target.path()).unwrap().len(), 1);
        assert_eq!(apply_memory.usage().used, 0);
    }

    #[test]
    fn one_byte_short_memory_and_wrong_start_head_fail_before_page_write() {
        let records = fixture_records();
        let target = target_with_first_record(&records);
        let (receiver, source) = package_source(&records[1..2], false);
        let plan_memory = SharedMemoryBudget::new(1024 * 1024);
        let plan = freeze(
            &source,
            &receiver,
            2,
            ReplicationInstallConfig::default(),
            &plan_memory,
            deadline(),
        )
        .unwrap();
        let required = usize::try_from(plan.summary.maximum_decoded_page_bytes).unwrap()
            + usize::try_from(plan.summary.maximum_encoded_page_bytes).unwrap();
        let short = SharedMemoryBudget::new(required - 1);
        let error = apply_frozen_plan(
            target.path(),
            &source,
            &plan,
            WalConfig::default(),
            device_io(),
            WalRecoveryMemory::standalone(cognivium_wal::DEFAULT_RECOVERY_MEMORY_HARD_BYTES),
            WalApplyOptions::default(),
            &short,
            deadline(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("MEMORY_BUDGET_EXCEEDED"));
        assert_eq!(short.usage().used, 0);
        assert_eq!(source.page_reads.load(Ordering::Relaxed), 0);
        assert_eq!(crate::wal::verify_database(target.path()).unwrap().len(), 1);

        let empty = persistent_directory();
        drop(Wal::open(empty.path()).unwrap());
        let memory = SharedMemoryBudget::new(required);
        let reads_before = source.page_reads.load(Ordering::Relaxed);
        assert!(matches!(
            apply_frozen_plan(
                empty.path(),
                &source,
                &plan,
                WalConfig::default(),
                device_io(),
                WalRecoveryMemory::standalone(cognivium_wal::DEFAULT_RECOVERY_MEMORY_HARD_BYTES),
                WalApplyOptions::default(),
                &memory,
                deadline(),
            ),
            Err(Error::Corruption { .. })
        ));
        assert_eq!(source.page_reads.load(Ordering::Relaxed), reads_before);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn empty_plan_syncs_existing_head_without_reading_a_package() {
        let records = fixture_records();
        let target = target_with_first_record(&records);
        let (receiver, source) = package_source(&records[1..2], false);
        let plan_memory = SharedMemoryBudget::new(1024 * 1024);
        let plan = freeze(
            &source,
            &receiver,
            1,
            ReplicationInstallConfig::default(),
            &plan_memory,
            deadline(),
        )
        .unwrap();
        let apply_memory = SharedMemoryBudget::new(1);
        let receipt = apply_frozen_plan(
            target.path(),
            &source,
            &plan,
            WalConfig::default(),
            device_io(),
            WalRecoveryMemory::standalone(cognivium_wal::DEFAULT_RECOVERY_MEMORY_HARD_BYTES),
            WalApplyOptions::default(),
            &apply_memory,
            deadline(),
        )
        .unwrap();
        assert_eq!(receipt.wal_head, 1);
        assert_eq!(receipt.packages, 0);
        assert_eq!(receipt.records, 0);
        assert_eq!(source.page_reads.load(Ordering::Relaxed), 0);
        assert_eq!(apply_memory.usage().used, 0);
    }

    fn fixture_records() -> Vec<crate::model::DurableRecord> {
        let directory = persistent_directory();
        let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        for ordinal in 1..=3 {
            database
                .ingest(
                    "tenant-replica",
                    &format!("install-{ordinal}"),
                    crate::engine::tests::input(),
                )
                .unwrap();
        }
        drop(database);
        crate::wal::verify_database(directory.path()).unwrap()
    }

    fn target_with_first_record(records: &[crate::model::DurableRecord]) -> tempfile::TempDir {
        let target = persistent_directory();
        let (mut wal, recovered) = Wal::open(target.path()).unwrap();
        assert!(recovered.is_empty());
        wal.append(&records[0]).unwrap();
        wal.sync().unwrap();
        drop(wal);
        target
    }

    fn package_source(
        records: &[crate::model::DurableRecord],
        pretty: bool,
    ) -> (ReplicationReceiverState, MemorySource) {
        let seed = ReplicationSeed {
            lineage_id: LineageId::parse("lineage-wal-apply").unwrap(),
            source_id: SourceId::parse("source-wal-apply").unwrap(),
            term: 3,
            base_commit_seq: 1,
            backup_manifest_digest: Digest::blake3(b"wal-apply-backup"),
        };
        let receiver = ReplicationReceiverState::from_seed(seed).unwrap();
        let encoded = encode_raw_page(
            &records
                .iter()
                .map(|record| ReplicationRecord {
                    commit_seq: record.commit_seq(),
                    payload: if pretty {
                        serde_json::to_vec_pretty(record).unwrap()
                    } else {
                        serde_json::to_vec(record).unwrap()
                    },
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let descriptor = encoded.descriptor(0, 0).unwrap();
        let mut batch = ReplicationBatch {
            format_version: REPLICATION_FORMAT_VERSION,
            lineage_id: receiver.seed.lineage_id.clone(),
            source_id: receiver.source_id.clone(),
            term: receiver.term,
            seed_digest: receiver.seed.canonical_digest(),
            first_commit_seq: descriptor.first_commit_seq,
            last_commit_seq: descriptor.last_commit_seq,
            record_count: u64::try_from(records.len()).unwrap(),
            previous_package_digest: receiver.last_package_digest.clone(),
            payload_bytes: u64::try_from(encoded.bytes.len()).unwrap(),
            payload_digest: Digest::blake3(&encoded.bytes),
            pages: vec![descriptor],
            package_digest: Digest::blake3(b"pending-wal-apply"),
        };
        batch.package_digest = batch.canonical_digest();
        (
            receiver,
            MemorySource {
                batch,
                page: encoded.bytes,
                page_reads: AtomicUsize::new(0),
            },
        )
    }

    fn persistent_directory() -> tempfile::TempDir {
        tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap()
    }

    fn device_io() -> DeviceIoGovernor {
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap()
    }

    fn deadline() -> Deadline {
        Deadline::after(Duration::from_secs(30))
    }
}
