use std::path::Path;

use cognivium_common::{Deadline, SharedMemoryBudget, StableError};
use cognivium_replication_encrypted_local::{
    EncryptedReplicationExportRequest, EncryptedSourceControl, EncryptedSourceExportReceipt,
};
use cognivium_resource_governor::DeviceIoGovernor;

use super::{EncryptedDatabaseRuntime, common_ready_head_locked};
use crate::engine::{
    Error, Result, backup,
    encrypted_replication::ENCRYPTED_REPLICATION_DIRECTORY,
    persistence::corrupt_message,
    replication::{
        ReplicationExportRequest, replication_error, serialization::CanonicalRecordBuffer,
    },
};

impl EncryptedDatabaseRuntime {
    #[cfg(all(test, feature = "fault-injection"))]
    pub(in crate::engine) fn capture_replication_control_for_test(
        &self,
        deadline: Deadline,
    ) -> Result<cognivium_replication_encrypted_local::EncryptedSourceControlSnapshot> {
        self.encrypted_replication
            .configured_source()?
            .capture_control_snapshot(deadline)
            .map_err(replication_error)
    }

    #[cfg(all(test, feature = "fault-injection"))]
    pub(in crate::engine) fn capture_replication_catalog_for_test(
        &self,
        deadline: Deadline,
    ) -> Result<cognivium_replication_encrypted_local::EncryptedSourceCatalogSnapshot> {
        self.encrypted_replication
            .configured_source()?
            .capture_catalog_snapshot(
                cognivium_replication_encrypted_local::EncryptedSourceBackupMode::RetainedInventory,
                deadline,
            )
            .map_err(replication_error)
    }

    /// Public-owner adapter. Source, memory and cumulative I/O are selected by
    /// this database runtime and cannot be substituted by the caller.
    pub(in crate::engine) fn export_owned_encrypted_replication_package(
        &self,
        request: ReplicationExportRequest,
        deadline: Deadline,
    ) -> Result<Option<cognivium_replication_api::ReplicationBatch>> {
        let inner = self.lock()?;
        let head = common_ready_head_locked(&inner)?;
        deadline.check().map_err(encrypted_replication_error)?;
        let source = self.encrypted_replication.configured_source()?;
        let operation_io = self
            .encrypted_replication
            .observe_export_operation(deadline)?;
        let request = EncryptedReplicationExportRequest {
            last_commit_seq: request.last_commit_seq,
            target_page_bytes: request.target_page_bytes,
            maximum_pages: request.maximum_pages,
            maximum_payload_bytes: request.maximum_payload_bytes,
            encoding: request.encoding,
        };
        export_encrypted_replication_package_locked(
            &inner,
            head,
            &source,
            self.encrypted_replication.export_memory(),
            &operation_io,
            request,
            deadline,
        )
        .map(|receipt| receipt.map(|receipt| receipt.batch().clone()))
    }

    /// Export one package while the database transaction owner, encrypted WAL
    /// range and source-control operation remain frozen in that lock order.
    pub(in crate::engine) fn export_encrypted_replication_package(
        &self,
        source: &EncryptedSourceControl,
        export_memory: &SharedMemoryBudget,
        operation_io: &DeviceIoGovernor,
        request: EncryptedReplicationExportRequest,
        deadline: Deadline,
    ) -> Result<Option<EncryptedSourceExportReceipt>> {
        let inner = self.lock()?;
        let head = common_ready_head_locked(&inner)?;
        deadline.check().map_err(encrypted_replication_error)?;
        export_encrypted_replication_package_locked(
            &inner,
            head,
            source,
            export_memory,
            operation_io,
            request,
            deadline,
        )
    }
}

fn export_encrypted_replication_package_locked(
    inner: &super::Inner,
    head: u64,
    source: &EncryptedSourceControl,
    export_memory: &SharedMemoryBudget,
    operation_io: &DeviceIoGovernor,
    request: EncryptedReplicationExportRequest,
    deadline: Deadline,
) -> Result<Option<EncryptedSourceExportReceipt>> {
    validate_source_owner(&inner.replayed, source)?;
    // Admit the maximum canonical record before source begin can create a
    // package staging directory or invoke KMS.
    let mut records = CanonicalRecordBuffer::new(export_memory)?;
    let Some(mut session) = source
        .begin_export_with_resources(head, request, operation_io, export_memory, deadline)
        .map_err(encrypted_replication_error)?
    else {
        return Ok(None);
    };
    let range =
        cognivium_wal::WalCommitRange::new(session.first_commit_seq(), session.last_commit_seq())
            .map_err(encrypted_replication_error)?;

    let operation_io = session.io_account().clone();
    let operation_deadline = session.deadline();
    let mut semantic_error = None;
    let inspection = inner
        .replayed
        .wal
        .access()?
        .visit_authenticated_range_with_io_until(
            range,
            &operation_io,
            operation_deadline,
            |frame| {
                let sequence = frame.commit_seq;
                let result = crate::wal::decode_frame(frame, Some(sequence)).and_then(|record| {
                    if !record.supported_format_pair() {
                        return Err(corrupt_message(
                            "encrypted replication WAL record format is unsupported",
                        ));
                    }
                    let encoded = records.encode(&record)?;
                    session
                        .push_authenticated_record(sequence, encoded)
                        .map_err(encrypted_replication_error)
                });
                match result {
                    Ok(()) => Ok(()),
                    Err(error) => {
                        semantic_error = Some(error);
                        Err(StableError::new(
                            "ENCRYPTED_REPLICATION_SEMANTIC_ABORT",
                            "encrypted replication semantic export aborted",
                        ))
                    }
                }
            },
        );
    if let Some(error) = semantic_error {
        return Err(error);
    }
    let inspection = inspection.map_err(encrypted_replication_error)?;
    if inspection.first_commit_seq != session.first_commit_seq()
        || inspection.last_commit_seq != session.last_commit_seq()
        || inspection.record_count != session.accepted_records()
    {
        return Err(corrupt_message(
            "encrypted replication WAL and source coverage differ",
        ));
    }
    session
        .finish()
        .map(Some)
        .map_err(encrypted_replication_error)
}

fn validate_source_owner(
    replayed: &super::super::EncryptedReplayedBootstrap,
    source: &EncryptedSourceControl,
) -> Result<()> {
    let hook_digest = backup::hook_trust_snapshot_digest(&replayed.config)?.ok_or_else(|| {
        Error::CodedConflict {
            code: "HOOK_TRUST_SNAPSHOT_REQUIRED".into(),
            message: "encrypted replication requires an operator Hook trust snapshot".into(),
        }
    })?;
    let root = crate::engine::encrypted_database::lexical_absolute(
        &replayed.database_dir.join(ENCRYPTED_REPLICATION_DIRECTORY),
    )?;
    source
        .validate_owner_context(
            Path::new(&root),
            replayed.backup_root.database_id,
            replayed.backup_root.security_domain,
            &replayed.backup_root.active_key_id,
            &replayed.backup_root.historical_key_ids,
            &hook_digest,
        )
        .map_err(encrypted_replication_error)
}

fn encrypted_replication_error(error: StableError) -> Error {
    match error.code.as_str() {
        "REPLICATION_EXPORT_RANGE" | "REPLICA_RESEED_REQUIRED" => Error::CodedConflict {
            code: error.code,
            message: error.message,
        },
        "REPLICATION_EXPORT_SEQUENCE"
        | "REPLICATION_EXPORT_SESSION"
        | "REPLICATION_EXPORT_STATE" => {
            corrupt_message(format!("{}: {}", error.code, error.message))
        }
        _ => replication_error(error),
    }
}
