use std::sync::Arc;

use cognivium_index_api::{IndexScrubReport, MutableIndex};

use super::*;

#[derive(Debug, Serialize)]
pub struct IndexScrubVerification {
    pub index_id: IndexId,
    pub generation: Generation,
    pub provider: ProviderId,
    pub integrity: IndexScrubReport,
}

#[derive(Debug, Serialize)]
pub struct VerificationReport {
    pub valid: bool,
    pub transaction_count: usize,
    pub commit_seq: u64,
    pub claims: usize,
    pub evidence: usize,
    pub security_labels_checked: u64,
    pub index_scrubs: Vec<IndexScrubVerification>,
    pub index_checked_files: u64,
    pub index_checked_entries: u64,
    pub index_checked_pages: u64,
    pub index_checked_bytes: u64,
}

#[derive(Debug, Default)]
pub(super) struct IndexScrubAggregate {
    pub(super) indexes: Vec<IndexScrubVerification>,
    pub(super) checked_files: u64,
    pub(super) checked_entries: u64,
    pub(super) checked_pages: u64,
    pub(super) checked_bytes: u64,
}

pub(super) fn validate_config(config: &DatabaseConfig) -> Result<()> {
    if let Some(encryption) = &config.encryption {
        encryption.validate()?;
    }
    if config.storage_reencryption.enabled && config.encryption.is_none() {
        return Err(Error::InvalidInput(
            "Storage reencryption requires an encrypted database profile".into(),
        ));
    }
    config.index_reencryption.validate()?;
    if config.index_reencryption.enabled
        && (config.encryption.is_none() || !config.access_mode.writable())
    {
        return Err(Error::InvalidInput(
            "Index reencryption requires a writable encrypted database profile".into(),
        ));
    }
    #[cfg(feature = "fault-injection")]
    if config.index_reencryption_faults.is_some() && !config.index_reencryption.enabled {
        return Err(Error::InvalidInput(
            "Index reencryption fault controllers require enabled Index reencryption".into(),
        ));
    }
    #[cfg(feature = "fault-injection")]
    if config.key_dependency_audit_faults.is_some() && config.encryption.is_none() {
        return Err(Error::InvalidInput(
            "key dependency audit fault controllers require an encrypted profile".into(),
        ));
    }
    config
        .retention_catalog_limits
        .validate()
        .map_err(|error| Error::InvalidInput(error.to_string()))?;
    config.query_pages.validate()?;
    if config.index_scrub_io_budget_bytes == 0
        || !(1..=MAX_INDEX_SCRUB_TIMEOUT_MILLIS).contains(&config.index_scrub_timeout_millis)
    {
        return Err(Error::InvalidInput(
            "index scrub I/O budget or timeout is outside its supported range".into(),
        ));
    }
    Ok(())
}

pub(super) struct OpenValidation {
    pub ordered_identity_provider: Arc<dyn cognivium_index_ordered::OrderedIdentityProvider>,
    pub recovery_proof_memory_limit: usize,
}

/// Side-effect-free validation shared by plaintext and encrypted startup.
/// Keep device resolution, directory creation and every KMS call after this
/// function so an invalid policy cannot leave a partial physical root.
pub(super) fn validate_open_policies(
    config: &DatabaseConfig,
    runtime: &DatabaseRuntime,
) -> Result<OpenValidation> {
    let ordered_identity_provider = runtime
        .ordered_identity_registry()
        .provider(&config.ordered_identity_provider)
        .map_err(|error| Error::InvalidInput(format!("{}: {}", error.code, error.message)))?;
    config.wal.validate().map_err(wal::map_error)?;
    cognivium_backup_local::validate_backup_capacity_emergency_reserve_bytes(
        config.backup_capacity_emergency_reserve_bytes,
    )
    .map_err(resource_error)?;
    config.storage.validate().map_err(resource_error)?;
    config.recovery.validate()?;
    config.retention_runtime.validate()?;
    config.artifact_purge.validate()?;
    config.observation_quarantine.validate()?;
    if let Some(external) = &config.precomputed_sparse {
        if config.learned_sparse.is_some() {
            return Err(Error::InvalidInput(
                "select a single claim-sparse projection".into(),
            ));
        }
        external.validate(&config.resources)?;
    }
    learned_sparse::validate_config(config.learned_sparse.as_ref(), &config.resources)?;
    config
        .resources
        .validate_child_memory_limit(config.retention_runtime.worker_operation_memory_hard_bytes)
        .map_err(resource_error)?;
    let recovery_proof_memory_limit =
        recovery::RecoveryProofMemory::required_limit(&config.recovery)?;
    index_resources::validate_index_memory_resource_config(config)?;
    config.resources.validate().map_err(resource_error)?;
    if config.history_directory_limit() == 0
        || config.history_directory_limit() > config.resources.retained_memory_hard_bytes
    {
        return Err(Error::InvalidInput(
            "history directory memory limit must fit retained memory".into(),
        ));
    }
    config
        .resources
        .validate_child_memory_limit(config.storage.memtable_retained_hard_bytes)
        .map_err(resource_error)?;
    config
        .resources
        .validate_child_memory_limit(config.storage.metadata_scan_memory_hard_bytes)
        .map_err(resource_error)?;
    config
        .resources
        .validate_child_memory_limit(config.wal.recovery_memory_hard_bytes)
        .map_err(resource_error)?;
    config
        .resources
        .validate_child_memory_limit(recovery_proof_memory_limit)
        .map_err(resource_error)?;
    config.replication.validate().map_err(resource_error)?;
    config
        .encrypted_replication
        .validate(&config.resources)
        .map_err(resource_error)?;
    config
        .resources
        .validate_child_memory_limit(config.replication_control_memory_hard_bytes)
        .map_err(resource_error)?;
    config
        .resources
        .validate_child_memory_limit(config.replication_export_memory_hard_bytes)
        .map_err(resource_error)?;
    config
        .resources
        .validate_child_memory_limit(config.replication_transfer_memory_hard_bytes)
        .map_err(resource_error)?;
    config
        .replication_install
        .validate(&config.resources)
        .map_err(resource_error)?;
    config
        .replication_generation
        .validate(&config.resources, &runtime.integrity_tree_registry())
        .map_err(resource_error)?;
    config
        .replication_scrub
        .validate(&config.resources, config.replication)
        .map_err(resource_error)?;
    let replication_control_required = config
        .replication
        .source_state_update_memory_upper_bound()
        .map_err(resource_error)?
        .max(
            config
                .replication
                .retention_state_update_memory_upper_bound()
                .map_err(resource_error)?,
        );
    if config.replication_control_memory_hard_bytes < replication_control_required {
        return Err(Error::InvalidInput(
            "replication control memory cannot hold one atomic source or retention update".into(),
        ));
    }
    let replication_transfer_required =
        replication::minimum_transfer_memory_bytes(config.replication).map_err(resource_error)?;
    if config.replication_transfer_memory_hard_bytes < replication_transfer_required {
        return Err(Error::InvalidInput(
            "replication transfer memory cannot hold one maximum manifest or encoded page".into(),
        ));
    }
    if !(1..=1_024).contains(&config.replication_transfer_max_concurrent_requests) {
        return Err(Error::InvalidInput(
            "replication transfer concurrency must be between 1 and 1024".into(),
        ));
    }
    config
        .projection_migration
        .validate(&config.resources)
        .map_err(resource_error)?;
    codec_resources::validate_columnar_read_memory_resource_config(config)?;
    codec_resources::validate_page_codec_resource_config(config)?;
    Ok(OpenValidation {
        ordered_identity_provider,
        recovery_proof_memory_limit,
    })
}

pub(super) fn check_deadline(deadline: Option<Deadline>) -> Result<()> {
    deadline
        .map(Deadline::check)
        .transpose()
        .map_err(|_| Error::DeadlineExceeded)?;
    Ok(())
}

pub(super) fn scrub_active_indexes(
    database: &Database,
    deadline: Option<Deadline>,
) -> Result<IndexScrubAggregate> {
    check_deadline(deadline)?;
    let scrub_deadline = Deadline::after(Duration::from_millis(
        database.config.index_scrub_timeout_millis,
    ));
    let effective_deadline = deadline.map_or(scrub_deadline, |value| value.min(scrub_deadline));
    database
        .state
        .read()
        .map_err(lock_error)?
        .catalog
        .index_catalog
        .verify(Some(effective_deadline))
        .map_err(|error| {
            if error.code == "DEADLINE_EXCEEDED" || effective_deadline.check().is_err() {
                Error::DeadlineExceeded
            } else {
                index_error(error)
            }
        })?;
    let mut indexes = freeze_active_indexes(database)?;
    indexes.sort_by(|left, right| {
        left.descriptor()
            .id
            .cmp(&right.descriptor().id)
            .then_with(|| {
                left.descriptor()
                    .generation
                    .cmp(&right.descriptor().generation)
            })
    });
    indexes.dedup_by(|left, right| {
        left.descriptor().id == right.descriptor().id
            && left.descriptor().generation == right.descriptor().generation
    });

    let mut budget = ResourceBudget::new(
        usize::MAX,
        database.config.index_scrub_io_budget_bytes,
        effective_deadline,
    );
    let _io_scope = IoContext::maintenance().enter().map_err(resource_error)?;
    let mut aggregate = IndexScrubAggregate::default();
    aggregate.indexes.reserve(indexes.len());
    for index in indexes {
        check_deadline(Some(effective_deadline))?;
        let descriptor = index.descriptor();
        let result = index.scrub(&mut budget).map_err(|error| {
            if error.code == "DEADLINE_EXCEEDED" || effective_deadline.check().is_err() {
                Error::DeadlineExceeded
            } else {
                index_error(error)
            }
        })?;
        check_deadline(Some(effective_deadline))?;
        aggregate.checked_files = checked_add(
            aggregate.checked_files,
            u64::from(result.checked_files),
            "file",
        )?;
        aggregate.checked_entries =
            checked_add(aggregate.checked_entries, result.checked_entries, "entry")?;
        aggregate.checked_pages =
            checked_add(aggregate.checked_pages, result.checked_pages, "page")?;
        aggregate.checked_bytes =
            checked_add(aggregate.checked_bytes, result.checked_bytes, "byte")?;
        aggregate.indexes.push(IndexScrubVerification {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
            provider: descriptor.provider.clone(),
            integrity: result,
        });
    }
    check_deadline(Some(effective_deadline))?;
    Ok(aggregate)
}

fn freeze_active_indexes(database: &Database) -> Result<Vec<Arc<dyn MutableIndex>>> {
    let mut indexes = vec![
        database.claim_index.read().map_err(lock_error)?.clone(),
        database
            .claim_vector_index
            .read()
            .map_err(lock_error)?
            .clone(),
        database
            .claim_graph_index
            .read()
            .map_err(lock_error)?
            .clone(),
        database.resource_index.read().map_err(lock_error)?.clone(),
        database
            .memory_fulltext_index
            .read()
            .map_err(lock_error)?
            .clone(),
        database
            .memory_temporal_index
            .read()
            .map_err(lock_error)?
            .clone(),
    ];
    if let Some(index) = database
        .claim_graph_analytics_index
        .read()
        .map_err(lock_error)?
        .clone()
    {
        indexes.push(index);
    }
    if let Some(index) = database
        .claim_sparse_index
        .read()
        .map_err(lock_error)?
        .clone()
    {
        indexes.push(index);
    }
    Ok(indexes)
}

fn checked_add(left: u64, right: u64, kind: &str) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| corrupt_message(format!("Index scrub checked {kind} count overflow")))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use cognivium_index_api::{IndexStatistics, IndexWatermark};

    use super::*;

    #[test]
    fn index_reencryption_requires_writable_encrypted_profile() {
        let mut config = DatabaseConfig::new("unused");
        config.index_reencryption.enabled = true;
        assert!(matches!(
            validate_config(&config),
            Err(Error::InvalidInput(_))
        ));

        config.encryption =
            Some(DatabaseEncryptionConfig::new([1; 16], [2; 16], "test-active-key").unwrap());
        config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
        assert!(matches!(
            validate_config(&config),
            Err(Error::InvalidInput(_))
        ));

        config.access_mode = DatabaseAccessMode::ReadWrite;
        validate_config(&config).unwrap();

        #[cfg(feature = "fault-injection")]
        {
            config.index_reencryption.enabled = false;
            config.index_reencryption_faults = Some(Default::default());
            assert!(matches!(
                validate_config(&config),
                Err(Error::InvalidInput(_))
            ));
        }
    }

    #[cfg(feature = "fault-injection")]
    #[test]
    fn key_dependency_audit_faults_require_encrypted_profile() {
        let mut config = DatabaseConfig::new("unused");
        config.key_dependency_audit_faults = Some(Default::default());
        assert!(matches!(
            validate_config(&config),
            Err(Error::InvalidInput(_))
        ));
        config.encryption = Some(
            crate::engine::DatabaseEncryptionConfig::new(
                [1; 16],
                [2; 16],
                "kms://audit-fault-test",
            )
            .unwrap(),
        );
        validate_config(&config).unwrap();
    }

    #[derive(Debug)]
    struct SlowScrubIndex {
        inner: Arc<dyn MutableIndex>,
        descriptor: IndexDescriptor,
        called: Arc<AtomicBool>,
    }

    impl Index for SlowScrubIndex {
        fn descriptor(&self) -> &IndexDescriptor {
            &self.descriptor
        }

        fn watermark(&self) -> IndexWatermark {
            self.inner.watermark()
        }

        fn search(
            &self,
            query: &IndexQuery,
            budget: &mut ResourceBudget,
        ) -> cognivium_common::Result<cognivium_types::CandidateSet> {
            self.inner.search(query, budget)
        }

        fn statistics(&self) -> cognivium_common::Result<IndexStatistics> {
            self.inner.statistics()
        }

        fn verify(&self) -> cognivium_common::Result<()> {
            self.inner.verify()
        }

        fn scrub(&self, budget: &mut ResourceBudget) -> cognivium_common::Result<IndexScrubReport> {
            self.called.store(true, Ordering::SeqCst);
            let remaining = budget.deadline().remaining();
            if !remaining.is_zero() {
                std::thread::sleep(remaining);
            }
            while budget.check_deadline().is_ok() {
                std::thread::yield_now();
            }
            Ok(IndexScrubReport {
                depth: cognivium_index_api::IndexIntegrityDepth::Structural,
                checked_files: 0,
                checked_entries: 0,
                checked_pages: 0,
                checked_bytes: 0,
            })
        }

        fn resident_memory_bytes(&self) -> cognivium_common::Result<u64> {
            self.inner.resident_memory_bytes()
        }
    }

    impl MutableIndex for SlowScrubIndex {
        fn apply_memory(
            &self,
            deltas: &[IndexDelta],
        ) -> cognivium_common::Result<cognivium_index_api::memory::IndexMemoryEstimate> {
            self.inner.apply_memory(deltas)
        }

        fn apply(&self, deltas: &[IndexDelta]) -> cognivium_common::Result<IndexWatermark> {
            self.inner.apply(deltas)
        }

        fn flush(&self) -> cognivium_common::Result<IndexWatermark> {
            self.inner.flush()
        }
    }

    #[test]
    fn index_scrub_rejects_a_provider_that_returns_after_deadline() {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        let called = Arc::new(AtomicBool::new(false));
        let original = database.resource_index.read().unwrap().clone();
        let mut descriptor = original.descriptor().clone();
        descriptor.id = IndexId::parse("000-deadline-test").unwrap();
        *database.resource_index.write().unwrap() = Arc::new(SlowScrubIndex {
            inner: original,
            descriptor,
            called: called.clone(),
        });
        let result =
            scrub_active_indexes(&database, Some(Deadline::after(Duration::from_millis(100))));
        assert!(called.load(Ordering::SeqCst));
        assert!(matches!(result, Err(Error::DeadlineExceeded)));
    }

    #[test]
    fn storage_and_observation_scans_reject_expired_deadlines() {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        let expired = Deadline::after(Duration::ZERO);
        assert_eq!(
            database
                .storage
                .verify_active_files_with_deadline(expired)
                .unwrap_err()
                .code,
            "DEADLINE_EXCEEDED"
        );
        let state = database.state.read().unwrap();
        assert!(matches!(
            observation_quarantine::verify_persistent_schedule_with_deadline(
                &database.storage,
                &state,
                expired,
            ),
            Err(Error::DeadlineExceeded)
        ));
    }
}
