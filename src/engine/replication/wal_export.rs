use cognivium_replication_local::{RawExportPlan, RawExportReceipt};

use super::{serialization::CanonicalRecordBuffer, *};

impl Database {
    pub(super) fn replication_promotion_record(
        &self,
    ) -> Result<cognivium_replication_api::ReplicationPromotionRecord> {
        self.replication.promotion_record()
    }

    pub(super) fn initialize_promoted_replication_source(
        &self,
        record: cognivium_replication_api::ReplicationPromotionRecord,
    ) -> Result<ReplicationSourceStatus> {
        if !self.config.access_mode.writable() {
            return Err(Error::CodedConflict {
                code: "READ_ONLY_REPLICA".into(),
                message: "a read-only replica cannot become a replication source".into(),
            });
        }
        record.validate().map_err(replication_error)?;
        let _operation = self.replication.begin_operation()?;
        let mut source = self.replication.source.write().map_err(lock_error)?;
        let _commit = self.lock_consistent_read()?;
        let state_head = self.state.read().map_err(lock_error)?.commit_seq;
        let wal_head = self.wal.lock().map_err(lock_error)?.snapshot().head;
        if state_head != wal_head {
            return Err(corrupt_message(
                "promotion observed different state and WAL heads",
            ));
        }
        self.replication
            .initialize_promoted_locked(&mut source, record, wal_head)
    }

    pub fn enable_replication_source(
        &self,
        request: ReplicationSourceEnableRequest,
    ) -> Result<ReplicationSourceStatus> {
        if !self.config.access_mode.writable() {
            return Err(Error::CodedConflict {
                code: "READ_ONLY_REPLICA".into(),
                message: "a read-only replica cannot become a replication source".into(),
            });
        }
        let backup_governor = self
            .device_io_runtime
            .acquire_existing_directory(&request.backup_directory, &self.config.resources.io)?;
        let (manifest, verification) = cognivium_backup_local::verify_with_manifest_and_governor(
            &request.backup_directory,
            &cognivium_backup_local::BackupLimits::default(),
            &backup_governor,
            IoContext::bulk(),
        )
        .map_err(replication_error)?;
        backup::validate_hook_trust_snapshot(&manifest, &self.config)?;
        let seed = ReplicationSeed {
            lineage_id: request.lineage_id,
            source_id: request.source_id,
            term: request.term,
            base_commit_seq: verification.commit_seq,
            backup_manifest_digest: verification.manifest_digest,
        };
        seed.validate().map_err(replication_error)?;
        // Global replication lock order: runtime operation -> source
        // configuration -> local control session (when needed) -> commit.
        let _operation = self.replication.begin_operation()?;
        let mut source = self.replication.source.write().map_err(lock_error)?;
        let _commit = self.lock_consistent_read()?;
        let state_head = self.state.read().map_err(lock_error)?.commit_seq;
        let wal_head = self.wal.lock().map_err(lock_error)?.snapshot().head;
        if state_head != wal_head {
            return Err(corrupt_message(
                "replication enable observed different state and WAL heads",
            ));
        }
        self.replication
            .initialize_locked(&mut source, seed, wal_head)
    }

    pub fn replication_source_status(&self) -> Result<ReplicationSourceStatus> {
        self.replication.status()
    }

    pub fn export_replication_package(
        &self,
        request: ReplicationExportRequest,
        deadline: Deadline,
    ) -> Result<Option<ReplicationBatch>> {
        if !self.config.access_mode.writable() {
            return Err(Error::CodedConflict {
                code: "READ_ONLY_REPLICA".into(),
                message: "a read-only replica cannot export source packages".into(),
            });
        }
        let _operation = self.replication.begin_operation()?;
        let source = self.replication.source.read().map_err(lock_error)?;
        let source = source.as_ref().ok_or_else(not_configured)?;
        let session = source
            .control
            .begin_operation()
            .map_err(replication_error)?;
        let _commit = self.lock_consistent_read()?;
        deadline.check().map_err(replication_error)?;
        let (wal_snapshot, recovery_memory) = {
            let wal = self.wal.lock().map_err(lock_error)?;
            wal.sync()?;
            (wal.snapshot(), wal.recovery_memory().clone())
        };
        let state_head = self.state.read().map_err(lock_error)?.commit_seq;
        if state_head != wal_snapshot.head {
            return Err(corrupt_message(
                "replication export observed different state and WAL heads",
            ));
        }
        session
            .reconcile_through(&source.packages, wal_snapshot.head)
            .map_err(replication_error)?;
        let state = session.state().map_err(replication_error)?;
        validate_source_head(&state, wal_snapshot.head)?;
        let first = state
            .exported_head
            .checked_add(1)
            .ok_or_else(|| Error::InvalidInput("replication source head is exhausted".into()))?;
        if first > wal_snapshot.head {
            return Ok(None);
        }
        let last = request.last_commit_seq.unwrap_or(wal_snapshot.head);
        if last < first || last > wal_snapshot.head {
            return Err(Error::CodedConflict {
                code: "REPLICATION_EXPORT_RANGE".into(),
                message: "replication export range is empty, overlapping or ahead".into(),
            });
        }
        let plan = RawExportPlan {
            lineage_id: state.seed.lineage_id.clone(),
            source_id: state.source_id.clone(),
            term: state.term,
            seed_digest: state.seed.canonical_digest(),
            first_commit_seq: first,
            last_commit_seq: last,
            previous_package_digest: state.last_package_digest.clone(),
            target_page_bytes: request.target_page_bytes,
            maximum_pages: request.maximum_pages,
            maximum_payload_bytes: request.maximum_payload_bytes,
        };
        drop(state);
        let mut records = CanonicalRecordBuffer::new(&self.replication.export_memory)?;
        let mut exporter = source
            .packages
            .begin_export(
                plan,
                request.encoding,
                &self.replication.export_memory,
                deadline,
            )
            .map_err(replication_error)?;
        let range = cognivium_wal::WalCommitRange::new(first, last).map_err(replication_error)?;
        let inspection = wal::visit_record_range_with_resources_and_context(
            &self.config.data_dir,
            &wal_snapshot.config,
            self.resource_governor.device_io(),
            &recovery_memory,
            IoContext::bulk(),
            range,
            |record| {
                let commit_seq = record.commit_seq();
                let encoded = records.encode(&record)?;
                exporter
                    .push(commit_seq, encoded)
                    .map_err(replication_error)
            },
        )?;
        let receipt = RawExportReceipt::new(
            inspection.first_commit_seq,
            inspection.last_commit_seq,
            inspection.record_count,
        )
        .map_err(replication_error)?;
        let batch = exporter.finish(receipt).map_err(replication_error)?;
        session
            .record_published(&source.packages, &batch)
            .map_err(replication_error)?;
        Ok(Some(batch))
    }
}
