use std::mem::size_of;

use cognivium_common::{Deadline, Digest, MemoryReservation, SharedMemoryBudget, StableError};
use cognivium_replication_api::{
    BatchAdmission, PackageSource, ReplicationBatch, ReplicationPage, ReplicationReceiverState,
};
use cognivium_resource_governor::ResourceGovernorConfig;

use super::super::*;

const BATCH_FIXED_MEMORY_BYTES: usize = 4 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicationInstallConfig {
    pub maximum_packages: usize,
    pub maximum_records: u64,
    pub maximum_pages: usize,
    pub maximum_encoded_bytes: u64,
    pub maximum_decoded_bytes: u64,
    pub plan_memory_hard_bytes: usize,
    pub apply_memory_hard_bytes: usize,
    pub generation_growth_reserve_bytes: u64,
}

impl Default for ReplicationInstallConfig {
    fn default() -> Self {
        Self {
            maximum_packages: 65_536,
            maximum_records: 1_000_000_000,
            maximum_pages: 1_048_576,
            maximum_encoded_bytes: 256 * 1024 * 1024 * 1024,
            maximum_decoded_bytes: 512 * 1024 * 1024 * 1024,
            plan_memory_hard_bytes: 256 * 1024 * 1024,
            apply_memory_hard_bytes: 256 * 1024 * 1024,
            generation_growth_reserve_bytes: 8 * 1024 * 1024 * 1024,
        }
    }
}

impl ReplicationInstallConfig {
    pub fn validate(self, resources: &ResourceGovernorConfig) -> cognivium_common::Result<Self> {
        self.validate_shape()?;
        resources.validate_child_memory_limit(self.plan_memory_hard_bytes)?;
        resources.validate_child_memory_limit(self.apply_memory_hard_bytes)?;
        Ok(self)
    }

    fn validate_shape(self) -> cognivium_common::Result<()> {
        if self.maximum_packages == 0
            || self.maximum_packages > 1_000_000
            || self.maximum_records == 0
            || self.maximum_pages == 0
            || self.maximum_pages > 16_777_216
            || self.maximum_encoded_bytes == 0
            || self.maximum_decoded_bytes == 0
            || self.plan_memory_hard_bytes == 0
            || self.apply_memory_hard_bytes == 0
            || self.generation_growth_reserve_bytes == 0
        {
            return Err(StableError::new(
                "REPLICATION_INSTALL_CONFIG",
                "replication install limits are outside supported bounds",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ReplicationInstallPlanSummary {
    pub start_head: u64,
    pub target_head: u64,
    pub packages: usize,
    pub records: u64,
    pub pages: usize,
    pub encoded_bytes: u64,
    pub decoded_bytes: u64,
    pub maximum_encoded_page_bytes: u32,
    pub maximum_decoded_page_bytes: u32,
    pub plan_digest: Digest,
}

#[derive(Debug)]
pub(super) struct FrozenInstallPlan {
    pub(super) batches: Vec<ReplicationBatch>,
    pub(super) final_receiver: ReplicationReceiverState,
    pub(super) summary: ReplicationInstallPlanSummary,
    _memory: MemoryReservation,
}

pub(super) fn freeze(
    source: &dyn PackageSource,
    initial: &ReplicationReceiverState,
    target_head: u64,
    limits: ReplicationInstallConfig,
    memory: &SharedMemoryBudget,
    deadline: Deadline,
) -> Result<FrozenInstallPlan> {
    limits.validate_shape().map_err(resource_error)?;
    initial.validate().map_err(replication_error)?;
    if target_head < initial.installed_head {
        return Err(Error::CodedConflict {
            code: "REPLICA_TARGET_STALE".into(),
            message: "replication install target is behind current receiver head".into(),
        });
    }
    let mut reservation = memory.reserve(0).map_err(resource_error)?;
    let mut batches = Vec::new();
    let mut receiver = initial.clone();
    let mut totals = PlanTotals::default();
    while receiver.installed_head < target_head {
        deadline.check().map_err(replication_error)?;
        if batches.len() >= limits.maximum_packages {
            return Err(limit("replication install package count exceeds its limit"));
        }
        let batch = source
            .next_batch(receiver.installed_head)
            .map_err(replication_error)?
            .ok_or_else(|| Error::CodedConflict {
                code: "REPLICA_PACKAGE_MISSING".into(),
                message: "replication source ended before the requested target".into(),
            })?;
        deadline.check().map_err(replication_error)?;
        if batch.last_commit_seq > target_head {
            return Err(Error::CodedConflict {
                code: "REPLICA_TARGET_BOUNDARY".into(),
                message: "replication target falls inside a package".into(),
            });
        }
        let admission = receiver.install(&batch).map_err(replication_error)?;
        if admission != BatchAdmission::Install {
            return Err(Error::CodedConflict {
                code: "REPLICA_SOURCE_STALLED".into(),
                message: "replication source returned a package that made no progress".into(),
            });
        }
        totals.add(&batch, limits)?;
        let charge = batch_memory_charge(&batch)?;
        reservation.grow(charge).map_err(replication_error)?;
        if batches.try_reserve_exact(1).is_err() {
            reservation.shrink(charge).map_err(resource_error)?;
            return Err(Error::InvalidInput(
                "replication install plan allocation failed".into(),
            ));
        }
        batches.push(batch);
    }
    let summary = totals.summary(initial.installed_head, target_head, &batches, &receiver)?;
    Ok(FrozenInstallPlan {
        batches,
        final_receiver: receiver,
        summary,
        _memory: reservation,
    })
}

#[derive(Debug, Default)]
struct PlanTotals {
    records: u64,
    pages: usize,
    encoded_bytes: u64,
    decoded_bytes: u64,
    maximum_encoded_page_bytes: u32,
    maximum_decoded_page_bytes: u32,
}

impl PlanTotals {
    fn add(&mut self, batch: &ReplicationBatch, limits: ReplicationInstallConfig) -> Result<()> {
        self.records = checked_u64(self.records, batch.record_count, "record")?;
        self.pages = self
            .pages
            .checked_add(batch.pages.len())
            .ok_or_else(|| limit("replication install page count overflows"))?;
        self.encoded_bytes = checked_u64(self.encoded_bytes, batch.payload_bytes, "encoded byte")?;
        for page in &batch.pages {
            self.decoded_bytes = checked_u64(
                self.decoded_bytes,
                u64::from(page.decoded_bytes),
                "decoded byte",
            )?;
            self.maximum_encoded_page_bytes =
                self.maximum_encoded_page_bytes.max(page.encoded_bytes);
            self.maximum_decoded_page_bytes =
                self.maximum_decoded_page_bytes.max(page.decoded_bytes);
        }
        if self.records > limits.maximum_records
            || self.pages > limits.maximum_pages
            || self.encoded_bytes > limits.maximum_encoded_bytes
            || self.decoded_bytes > limits.maximum_decoded_bytes
        {
            return Err(limit(
                "replication install cumulative package work exceeds its limit",
            ));
        }
        Ok(())
    }

    fn summary(
        &self,
        start_head: u64,
        target_head: u64,
        batches: &[ReplicationBatch],
        receiver: &ReplicationReceiverState,
    ) -> Result<ReplicationInstallPlanSummary> {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-replication-install-plan-v1\0");
        hasher.update(&start_head.to_be_bytes());
        hasher.update(&target_head.to_be_bytes());
        hasher.update(&usize_to_u64(batches.len(), "package")?.to_be_bytes());
        hasher.update(&self.records.to_be_bytes());
        hasher.update(&usize_to_u64(self.pages, "page")?.to_be_bytes());
        hasher.update(&self.encoded_bytes.to_be_bytes());
        hasher.update(&self.decoded_bytes.to_be_bytes());
        hasher.update(&self.maximum_encoded_page_bytes.to_be_bytes());
        hasher.update(&self.maximum_decoded_page_bytes.to_be_bytes());
        for batch in batches {
            update_digest(&mut hasher, &batch.package_digest)?;
        }
        update_digest(&mut hasher, &receiver.canonical_digest())?;
        Ok(ReplicationInstallPlanSummary {
            start_head,
            target_head,
            packages: batches.len(),
            records: self.records,
            pages: self.pages,
            encoded_bytes: self.encoded_bytes,
            decoded_bytes: self.decoded_bytes,
            maximum_encoded_page_bytes: self.maximum_encoded_page_bytes,
            maximum_decoded_page_bytes: self.maximum_decoded_page_bytes,
            plan_digest: Digest::from_blake3_bytes(*hasher.finalize().as_bytes()),
        })
    }
}

fn batch_memory_charge(batch: &ReplicationBatch) -> Result<usize> {
    batch
        .pages
        .len()
        .checked_mul(size_of::<ReplicationPage>() + 2 * size_of::<usize>())
        .and_then(|bytes| bytes.checked_add(BATCH_FIXED_MEMORY_BYTES))
        .ok_or_else(|| limit("replication install plan memory charge overflows"))
}

fn checked_u64(left: u64, right: u64, kind: &str) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit(format!("replication install {kind} count overflows")))
}

fn usize_to_u64(value: usize, kind: &str) -> Result<u64> {
    u64::try_from(value).map_err(|_| {
        limit(format!(
            "replication install {kind} count exceeds wire width"
        ))
    })
}

fn update_digest(hasher: &mut blake3::Hasher, digest: &Digest) -> Result<()> {
    hasher.update(&usize_to_u64(digest.algorithm.len(), "digest algorithm byte")?.to_be_bytes());
    hasher.update(digest.algorithm.as_bytes());
    hasher.update(&usize_to_u64(digest.value.len(), "digest value byte")?.to_be_bytes());
    hasher.update(digest.value.as_bytes());
    Ok(())
}

fn limit(message: impl Into<String>) -> Error {
    Error::InvalidInput(format!("REPLICATION_INSTALL_LIMIT: {}", message.into()))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use cognivium_replication_api::{
        LineageId, REPLICATION_FORMAT_VERSION, ReplicationCodec, ReplicationSeed, SourceId,
    };

    use super::*;

    #[derive(Debug)]
    struct QueueSource {
        batches: Mutex<VecDeque<ReplicationBatch>>,
        calls: AtomicUsize,
    }

    impl QueueSource {
        fn new(batches: Vec<ReplicationBatch>) -> Self {
            Self {
                batches: Mutex::new(batches.into()),
                calls: AtomicUsize::new(0),
            }
        }
    }

    impl PackageSource for QueueSource {
        fn next_batch(
            &self,
            _after_commit_seq: u64,
        ) -> cognivium_common::Result<Option<ReplicationBatch>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.batches.lock().unwrap().pop_front())
        }

        fn read_page(
            &self,
            _package: &Digest,
            _ordinal: u32,
            _output: &mut [u8],
        ) -> cognivium_common::Result<usize> {
            Err(StableError::new(
                "TEST_UNUSED",
                "plan must not read package pages",
            ))
        }
    }

    #[test]
    fn freezes_contiguous_chain_with_stable_summary_and_owned_memory() {
        let (initial, batches) = chain(&[(11, 12), (13, 15), (16, 16)]);
        let source = QueueSource::new(batches.clone());
        let per_batch = batch_memory_charge(&batches[0]).unwrap();
        let memory = SharedMemoryBudget::new(per_batch * batches.len());

        let plan = freeze(
            &source,
            &initial,
            16,
            ReplicationInstallConfig::default(),
            &memory,
            live_deadline(),
        )
        .unwrap();

        assert_eq!(source.calls.load(Ordering::Relaxed), 3);
        assert_eq!(plan.batches, batches);
        assert_eq!(plan.final_receiver.installed_head, 16);
        assert_eq!(plan.summary.start_head, 10);
        assert_eq!(plan.summary.target_head, 16);
        assert_eq!(plan.summary.packages, 3);
        assert_eq!(plan.summary.records, 6);
        assert_eq!(plan.summary.pages, 3);
        assert_eq!(plan.summary.encoded_bytes, 192);
        assert_eq!(plan.summary.decoded_bytes, 384);
        assert_eq!(plan.summary.maximum_encoded_page_bytes, 64);
        assert_eq!(plan.summary.maximum_decoded_page_bytes, 128);
        assert_eq!(
            plan.summary.plan_digest.value,
            "c392d010e3d21f43c554955b4df44e3053447ea76070495a64ea168b3c57ba09"
        );
        assert_eq!(memory.usage().used, per_batch * 3);
        drop(plan);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn empty_plan_never_consults_source_and_stale_target_is_rejected() {
        let (initial, _) = chain(&[]);
        let source = QueueSource::new(Vec::new());
        let memory = SharedMemoryBudget::new(1);
        let plan = freeze(
            &source,
            &initial,
            initial.installed_head,
            ReplicationInstallConfig::default(),
            &memory,
            live_deadline(),
        )
        .unwrap();
        assert!(plan.batches.is_empty());
        assert_eq!(source.calls.load(Ordering::Relaxed), 0);
        drop(plan);
        assert_eq!(memory.usage().used, 0);

        let error = freeze(
            &source,
            &initial,
            initial.installed_head - 1,
            ReplicationInstallConfig::default(),
            &memory,
            live_deadline(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("REPLICA_TARGET_STALE"));
        assert_eq!(source.calls.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn rejects_missing_packages_non_boundary_targets_and_no_progress() {
        let (initial, batches) = chain(&[(11, 12)]);
        let memory = SharedMemoryBudget::new(64 * 1024);
        let missing = QueueSource::new(Vec::new());
        assert!(
            freeze(
                &missing,
                &initial,
                11,
                ReplicationInstallConfig::default(),
                &memory,
                live_deadline(),
            )
            .unwrap_err()
            .to_string()
            .contains("REPLICA_PACKAGE_MISSING")
        );

        let boundary = QueueSource::new(batches.clone());
        assert!(
            freeze(
                &boundary,
                &initial,
                11,
                ReplicationInstallConfig::default(),
                &memory,
                live_deadline(),
            )
            .unwrap_err()
            .to_string()
            .contains("REPLICA_TARGET_BOUNDARY")
        );

        let mut advanced = initial.clone();
        advanced.install(&batches[0]).unwrap();
        let stalled = QueueSource::new(batches);
        assert!(
            freeze(
                &stalled,
                &advanced,
                13,
                ReplicationInstallConfig::default(),
                &memory,
                live_deadline(),
            )
            .unwrap_err()
            .to_string()
            .contains("REPLICA_SOURCE_STALLED")
        );
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn validates_continuity_before_retaining_plan_state() {
        let (initial, mut batches) = chain(&[(11, 11)]);
        batches[0].source_id = SourceId::parse("wrong-source").unwrap();
        batches[0].package_digest = batches[0].canonical_digest();
        let source = QueueSource::new(batches);
        let memory = SharedMemoryBudget::new(64 * 1024);
        let error = freeze(
            &source,
            &initial,
            11,
            ReplicationInstallConfig::default(),
            &memory,
            live_deadline(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("REPLICA_SOURCE_MISMATCH"));
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn hard_limits_deadline_and_one_byte_short_memory_fail_closed() {
        let (initial, batches) = chain(&[(11, 12), (13, 13)]);
        let defaults = ReplicationInstallConfig::default();
        for limits in [
            ReplicationInstallConfig {
                maximum_packages: 1,
                ..defaults
            },
            ReplicationInstallConfig {
                maximum_records: 1,
                ..defaults
            },
            ReplicationInstallConfig {
                maximum_encoded_bytes: 63,
                ..defaults
            },
            ReplicationInstallConfig {
                maximum_decoded_bytes: 127,
                ..defaults
            },
        ] {
            let source = QueueSource::new(batches.clone());
            let memory = SharedMemoryBudget::new(64 * 1024);
            let error =
                freeze(&source, &initial, 13, limits, &memory, live_deadline()).unwrap_err();
            assert!(error.to_string().contains("REPLICATION_INSTALL_LIMIT"));
            assert_eq!(memory.usage().used, 0);
        }

        let required = batch_memory_charge(&batches[0]).unwrap();
        let source = QueueSource::new(vec![batches[0].clone()]);
        let memory = SharedMemoryBudget::new(required - 1);
        let error = freeze(&source, &initial, 12, defaults, &memory, live_deadline()).unwrap_err();
        assert!(error.to_string().contains("MEMORY_BUDGET_EXCEEDED"));
        assert_eq!(memory.usage().used, 0);

        let source = QueueSource::new(vec![batches[0].clone()]);
        let memory = SharedMemoryBudget::new(required);
        let error = freeze(
            &source,
            &initial,
            12,
            defaults,
            &memory,
            Deadline::after(Duration::ZERO),
        )
        .unwrap_err();
        assert!(error.to_string().contains("DEADLINE_EXCEEDED"));
        assert_eq!(source.calls.load(Ordering::Relaxed), 0);
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn config_rejects_zero_and_parent_oversubscription() {
        let resources = ResourceGovernorConfig::default();
        let config = ReplicationInstallConfig {
            maximum_packages: 0,
            ..ReplicationInstallConfig::default()
        };
        assert_eq!(
            config.validate(&resources).unwrap_err().code,
            "REPLICATION_INSTALL_CONFIG"
        );
        let config = ReplicationInstallConfig {
            plan_memory_hard_bytes: resources.retained_memory_hard_bytes + 1,
            ..ReplicationInstallConfig::default()
        };
        assert_eq!(
            config.validate(&resources).unwrap_err().code,
            "RESOURCE_GOVERNOR_CONFIG"
        );
        let config = ReplicationInstallConfig {
            generation_growth_reserve_bytes: 0,
            ..ReplicationInstallConfig::default()
        };
        assert_eq!(
            config.validate(&resources).unwrap_err().code,
            "REPLICATION_INSTALL_CONFIG"
        );
        let config = ReplicationInstallConfig {
            apply_memory_hard_bytes: resources.retained_memory_hard_bytes + 1,
            ..ReplicationInstallConfig::default()
        };
        assert_eq!(
            config.validate(&resources).unwrap_err().code,
            "RESOURCE_GOVERNOR_CONFIG"
        );
    }

    fn chain(ranges: &[(u64, u64)]) -> (ReplicationReceiverState, Vec<ReplicationBatch>) {
        let initial = ReplicationReceiverState::from_seed(ReplicationSeed {
            lineage_id: LineageId::parse("lineage-plan").unwrap(),
            source_id: SourceId::parse("source-plan").unwrap(),
            term: 7,
            base_commit_seq: 10,
            backup_manifest_digest: Digest::blake3(b"plan-backup"),
        })
        .unwrap();
        let mut receiver = initial.clone();
        let mut batches = Vec::new();
        for &(first, last) in ranges {
            let mut batch = ReplicationBatch {
                format_version: REPLICATION_FORMAT_VERSION,
                lineage_id: receiver.seed.lineage_id.clone(),
                source_id: receiver.source_id.clone(),
                term: receiver.term,
                seed_digest: receiver.seed.canonical_digest(),
                first_commit_seq: first,
                last_commit_seq: last,
                record_count: last - first + 1,
                previous_package_digest: receiver.last_package_digest.clone(),
                payload_bytes: 64,
                payload_digest: Digest::blake3(&first.to_be_bytes()),
                pages: vec![ReplicationPage {
                    ordinal: 0,
                    first_commit_seq: first,
                    last_commit_seq: last,
                    encoded_offset: 0,
                    encoded_bytes: 64,
                    decoded_bytes: 128,
                    codec: ReplicationCodec::AdaptiveLz4Fast,
                    decoded_crc32: u32::try_from(first).unwrap(),
                }],
                package_digest: Digest::blake3(b"pending"),
            };
            batch.package_digest = batch.canonical_digest();
            receiver.install(&batch).unwrap();
            batches.push(batch);
        }
        (initial, batches)
    }

    fn live_deadline() -> Deadline {
        Deadline::after(Duration::from_secs(30))
    }
}
