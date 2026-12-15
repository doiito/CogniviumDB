use std::fmt;
use std::sync::MutexGuard;

use cognivium_common::{Deadline, Result, StableError};
use cognivium_replication_api::{BatchAdmission, ReplicationBatch};
use cognivium_replication_local::{
    RawExportPlan, RawExportReceipt, RawPackageExporter, ReplicationExportEncoding,
};
use cognivium_resource_governor::DeviceIoGovernor;

use super::{EncryptedSourceControl, lock_error};
use crate::{
    EncryptedPackageExportSession, EncryptedPackagePublication, EncryptedPackageReference,
    EncryptedPackageStore,
};

/// Logical bounds for one source-owned encrypted package export.
///
/// Source identity, term, seed, first sequence and predecessor digest are not
/// caller-controlled; [`EncryptedSourceControl::begin_export`] derives them
/// from the authenticated resident source head.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncryptedReplicationExportRequest {
    pub last_commit_seq: Option<u64>,
    pub target_page_bytes: u32,
    pub maximum_pages: usize,
    pub maximum_payload_bytes: u64,
    pub encoding: ReplicationExportEncoding,
}

impl Default for EncryptedReplicationExportRequest {
    fn default() -> Self {
        Self {
            last_commit_seq: None,
            target_page_bytes: 64 * 1024,
            maximum_pages: 65_536,
            maximum_payload_bytes: 4 * 1024 * 1024 * 1024,
            encoding: ReplicationExportEncoding::raw(),
        }
    }
}

/// Proof that one encrypted package and its catalog/source-head authority are
/// durably published under the same source operation lease.
#[derive(Clone)]
pub struct EncryptedSourceExportReceipt {
    publication: EncryptedPackagePublication,
}

impl fmt::Debug for EncryptedSourceExportReceipt {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedSourceExportReceipt")
            .field(
                "payload_physical_bytes",
                &self.publication.payload_physical_bytes(),
            )
            .field(
                "manifest_physical_bytes",
                &self.publication.manifest_physical_bytes(),
            )
            .finish_non_exhaustive()
    }
}

impl EncryptedSourceExportReceipt {
    pub fn batch(&self) -> &ReplicationBatch {
        self.publication.reference().batch()
    }

    pub fn reference(&self) -> &EncryptedPackageReference {
        self.publication.reference()
    }

    pub const fn payload_physical_bytes(&self) -> u64 {
        self.publication.payload_physical_bytes()
    }

    pub const fn manifest_physical_bytes(&self) -> u64 {
        self.publication.manifest_physical_bytes()
    }
}

/// One source-owned export. The caller must keep its independently frozen
/// authenticated WAL selection alive until this value is finished or dropped.
///
/// The session holds the source operation mutex, one absolute deadline and one
/// captured write-operation account across package, catalog and fixed-head
/// publication. Dropping it before `finish` never advances source authority.
pub struct EncryptedSourceExportSession<'a> {
    owner: &'a EncryptedSourceControl,
    _operation: MutexGuard<'a, ()>,
    store: EncryptedPackageStore,
    package: Option<EncryptedPackageExportSession>,
    plan: Option<RawExportPlan>,
    encoding: ReplicationExportEncoding,
    exporter: Option<RawPackageExporter>,
    first_commit_seq: u64,
    last_commit_seq: u64,
    governor: DeviceIoGovernor,
    deadline: Deadline,
    poisoned: bool,
}

impl fmt::Debug for EncryptedSourceExportSession<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedSourceExportSession")
            .field(
                "accepted_records",
                &self
                    .exporter
                    .as_ref()
                    .map_or(0, RawPackageExporter::accepted_records),
            )
            .finish_non_exhaustive()
    }
}

impl EncryptedSourceControl {
    /// Freezes this source while a caller streams a range selected from an
    /// independently authenticated, still-frozen encrypted WAL.
    ///
    /// `frozen_durable_head` is trusted only as a bound owned by the caller;
    /// this low-level crate cannot authenticate Engine WAL bytes. The Engine
    /// adapter must retain its database transaction/backup barrier and WAL
    /// selection for the complete returned session lifetime.
    pub fn begin_export(
        &self,
        frozen_durable_head: u64,
        request: EncryptedReplicationExportRequest,
        requested: Deadline,
    ) -> Result<Option<EncryptedSourceExportSession<'_>>> {
        self.begin_export_with_io(
            frozen_durable_head,
            request,
            &self.storage.store.governor,
            requested,
        )
    }

    /// Starts an export under a fresh caller-owned operation account from the
    /// same device domain as this durable owner. The captured account is used
    /// unchanged for package, catalog and source-head publication and can be
    /// shared with the caller's authenticated WAL range read.
    pub fn begin_export_with_io(
        &self,
        frozen_durable_head: u64,
        request: EncryptedReplicationExportRequest,
        operation_io: &DeviceIoGovernor,
        requested: Deadline,
    ) -> Result<Option<EncryptedSourceExportSession<'_>>> {
        let export_memory = self.storage.store.memory.clone();
        self.begin_export_with_resources(
            frozen_durable_head,
            request,
            operation_io,
            &export_memory,
            requested,
        )
    }

    /// Starts an export under fresh caller-owned I/O and memory capabilities.
    /// The memory preflight occurs before the caller reads its first WAL frame
    /// and before this crate invokes KMS or creates package staging.
    pub fn begin_export_with_resources(
        &self,
        frozen_durable_head: u64,
        request: EncryptedReplicationExportRequest,
        operation_io: &DeviceIoGovernor,
        export_memory: &cognivium_common::SharedMemoryBudget,
        requested: Deadline,
    ) -> Result<Option<EncryptedSourceExportSession<'_>>> {
        let operation = self.runtime.operation.lock().map_err(lock_error)?;
        let runtime = self.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        let (governor, deadline) = self
            .storage
            .write_operation_with_io(operation_io, requested)?;
        let state = &*runtime.state;
        if state.exported_head > frozen_durable_head {
            return Err(export_range(
                "encrypted replication source is ahead of the frozen durable head",
            ));
        }
        let first_commit_seq = state
            .exported_head
            .checked_add(1)
            .ok_or_else(|| export_range("encrypted replication source head is exhausted"))?;
        if first_commit_seq > frozen_durable_head {
            return Ok(None);
        }
        let last_commit_seq = request.last_commit_seq.unwrap_or(frozen_durable_head);
        if last_commit_seq < first_commit_seq || last_commit_seq > frozen_durable_head {
            return Err(export_range(
                "encrypted replication export range is empty, overlapping or ahead",
            ));
        }
        let plan = RawExportPlan {
            lineage_id: state.seed.lineage_id.clone(),
            source_id: state.source_id.clone(),
            term: state.term,
            seed_digest: state.seed.canonical_digest(),
            first_commit_seq,
            last_commit_seq,
            previous_package_digest: state.last_package_digest.clone(),
            target_page_bytes: request.target_page_bytes,
            maximum_pages: request.maximum_pages,
            maximum_payload_bytes: request.maximum_payload_bytes,
        };
        drop(runtime);

        let mut store = self.storage.store.clone();
        store.governor = governor.clone();
        store.memory = export_memory.clone();
        let common_memory = plan.memory_upper_bound_for_encoding(
            store.config.max_logical_manifest_bytes,
            request.encoding,
        )?;
        let physical_memory = crate::store::export_memory_upper_bound(&plan, store.config)?;
        let required_memory = common_memory
            .checked_add(physical_memory)
            .ok_or_else(|| export_range("encrypted replication export memory bound overflows"))?;
        let memory_admission = store.memory.reserve(required_memory)?;
        drop(memory_admission);
        Ok(Some(EncryptedSourceExportSession {
            owner: self,
            _operation: operation,
            store,
            package: None,
            plan: Some(plan),
            encoding: request.encoding,
            exporter: None,
            first_commit_seq,
            last_commit_seq,
            governor,
            deadline,
            poisoned: false,
        }))
    }
}

impl EncryptedSourceExportSession<'_> {
    pub const fn first_commit_seq(&self) -> u64 {
        self.first_commit_seq
    }

    pub const fn last_commit_seq(&self) -> u64 {
        self.last_commit_seq
    }

    pub fn accepted_records(&self) -> u64 {
        self.exporter
            .as_ref()
            .map_or(0, RawPackageExporter::accepted_records)
    }

    /// Exact cumulative I/O account captured for this export. Consumers may
    /// only reuse it for work that is part of the same frozen operation.
    pub fn io_account(&self) -> &DeviceIoGovernor {
        &self.governor
    }

    /// Effective absolute deadline after intersecting the caller request with
    /// the captured operation account. It is never renewed by later phases.
    pub const fn deadline(&self) -> Deadline {
        self.deadline
    }

    /// Adds one canonical durable-record payload already authenticated by the
    /// caller's frozen WAL owner. Sequence and coverage are independently
    /// enforced by the common package exporter.
    pub fn push_authenticated_record(&mut self, commit_seq: u64, payload: &[u8]) -> Result<()> {
        if self.poisoned {
            return Err(export_poisoned());
        }
        let expected = self
            .first_commit_seq
            .checked_add(self.accepted_records())
            .ok_or_else(|| export_sequence("encrypted replication export sequence overflows"))?;
        if commit_seq != expected || commit_seq > self.last_commit_seq {
            self.poisoned = true;
            return Err(export_sequence(
                "encrypted replication record sequence is not the unique next value",
            ));
        }
        if self.exporter.is_none()
            && let Err(error) = self.activate_exporter()
        {
            self.poisoned = true;
            return Err(error);
        }
        let result = self
            .exporter
            .as_mut()
            .ok_or_else(export_session_unavailable)?
            .push(commit_seq, payload);
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }

    /// Publishes package, immutable catalog entry and fixed source head while
    /// the source operation lease is still held.
    pub fn finish(mut self) -> Result<EncryptedSourceExportReceipt> {
        self.deadline.check()?;
        let receipt = RawExportReceipt::new(
            self.first_commit_seq,
            self.last_commit_seq,
            self.accepted_records(),
        )?;
        let exporter = self
            .exporter
            .take()
            .ok_or_else(export_session_unavailable)?;
        let batch = exporter.finish(receipt)?;
        let publication = self
            .package
            .as_ref()
            .ok_or_else(export_session_unavailable)?
            .take_publication(&batch)?;
        let mut runtime = self.owner.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        let admission = self.owner.record_published_locked(
            &mut runtime,
            &publication,
            &self.governor,
            self.deadline,
        )?;
        if admission != BatchAdmission::Install {
            return Err(StableError::new(
                "REPLICATION_EXPORT_STATE",
                "encrypted replication export did not install its unique next package",
            ));
        }
        Ok(EncryptedSourceExportReceipt { publication })
    }

    fn activate_exporter(&mut self) -> Result<()> {
        let plan = self.plan.take().ok_or_else(export_session_unavailable)?;
        let package = self.store.export_session(self.deadline)?;
        let exporter = RawPackageExporter::begin_with_sink_factory(
            plan,
            self.encoding,
            &package,
            &self.store.memory,
            self.deadline,
        )?;
        self.package = Some(package);
        self.exporter = Some(exporter);
        Ok(())
    }
}

fn export_range(message: &str) -> StableError {
    StableError::new("REPLICATION_EXPORT_RANGE", message)
}

fn export_session_unavailable() -> StableError {
    StableError::new(
        "REPLICATION_EXPORT_SESSION",
        "encrypted replication export session is unavailable",
    )
}

fn export_sequence(message: &str) -> StableError {
    StableError::new("REPLICATION_EXPORT_SEQUENCE", message)
}

fn export_poisoned() -> StableError {
    StableError::new(
        "REPLICATION_EXPORT_POISONED",
        "encrypted replication export previously failed",
    )
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::atomic::Ordering;
    use std::sync::{Arc, TryLockError};
    use std::time::Duration;

    use cognivium_common::{Deadline, Digest, SharedMemoryBudget};
    use cognivium_replication_api::PackageSource;
    use cognivium_replication_local::{ReplicationExportEncoding, visit_verified_package};
    use cognivium_resource_governor::{DeviceIoOperationLimits, IoGovernorConfig};

    use super::super::tests::{KEY_ID, Provider, open_store, seed};
    use super::*;

    fn request(encoding: ReplicationExportEncoding) -> EncryptedReplicationExportRequest {
        EncryptedReplicationExportRequest {
            last_commit_seq: Some(12),
            target_page_bytes: 16 * 1024,
            maximum_pages: 8,
            maximum_payload_bytes: 1024 * 1024,
            encoding,
        }
    }

    fn deadline() -> Deadline {
        Deadline::after(Duration::from_secs(30))
    }

    #[test]
    fn source_owned_session_publishes_all_codecs_and_reopens_exact_authority() {
        for encoding in [
            ReplicationExportEncoding::raw(),
            ReplicationExportEncoding::adaptive_lz4_fast(),
            ReplicationExportEncoding::adaptive_zstd_level1(),
        ] {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let provider = Arc::new(Provider::default());
            let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
            let hook_digest = Digest::blake3(b"source-owned-export-hook-snapshot");
            let store = open_store(root.path(), provider.clone(), memory.clone());
            let control = EncryptedSourceControl::initialize(
                store.clone(),
                vec![KEY_ID.into()],
                hook_digest.clone(),
                seed(),
                deadline(),
            )
            .unwrap();

            let mut session = control
                .begin_export(12, request(encoding), deadline())
                .unwrap()
                .unwrap();
            assert_eq!(session.first_commit_seq(), 11);
            assert_eq!(session.last_commit_seq(), 12);
            assert!(matches!(
                control.runtime.operation.try_lock(),
                Err(TryLockError::WouldBlock)
            ));
            let expected = [
                b"authenticated-encrypted-wal-record-11".to_vec(),
                b"authenticated-encrypted-wal-record-12".to_vec(),
            ];
            session.push_authenticated_record(11, &expected[0]).unwrap();
            session.push_authenticated_record(12, &expected[1]).unwrap();
            assert_eq!(session.accepted_records(), 2);
            let receipt = session.finish().unwrap();
            assert_eq!(receipt.batch().first_commit_seq, 11);
            assert_eq!(receipt.batch().last_commit_seq, 12);
            assert_eq!(receipt.batch().record_count, 2);
            assert_eq!(receipt.reference().batch(), receipt.batch());
            assert!(receipt.payload_physical_bytes() > 0);
            assert!(receipt.manifest_physical_bytes() > 0);
            assert_eq!(control.state().unwrap().exported_head, 12);

            let source = control.package_source(deadline()).unwrap();
            let decode_memory = SharedMemoryBudget::new(8 * 1024 * 1024);
            let mut actual = Vec::new();
            visit_verified_package(
                &source,
                receipt.batch(),
                &decode_memory,
                deadline(),
                |sequence, payload| {
                    actual.push((sequence, payload.to_vec()));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(
                actual,
                vec![(11, expected[0].clone()), (12, expected[1].clone())]
            );
            drop(source);
            drop(receipt);
            assert_eq!(decode_memory.usage().used, 0);
            drop(control);
            drop(store);
            assert_eq!(memory.usage().used, 0);

            let reopened_store = open_store(root.path(), provider, memory.clone());
            let reopened = EncryptedSourceControl::open(
                reopened_store.clone(),
                vec![KEY_ID.into()],
                hook_digest,
                deadline(),
            )
            .unwrap();
            assert_eq!(reopened.state().unwrap().exported_head, 12);
            let reopened_source = reopened.package_source(deadline()).unwrap();
            assert_eq!(
                reopened_source
                    .next_batch(10)
                    .unwrap()
                    .unwrap()
                    .record_count,
                2
            );
            drop(reopened_source);
            drop(reopened);
            drop(reopened_store);
            assert_eq!(memory.usage().used, 0);
        }
    }

    #[test]
    fn fresh_export_memory_has_an_exact_pre_io_boundary() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let provider = Arc::new(Provider::default());
        let control_memory = SharedMemoryBudget::new(128 * 1024 * 1024);
        let store = open_store(root.path(), provider.clone(), control_memory.clone());
        let control = EncryptedSourceControl::initialize(
            store,
            vec![KEY_ID.into()],
            Digest::blake3(b"source-export-memory-hook-snapshot"),
            seed(),
            deadline(),
        )
        .unwrap();
        let state = control.state().unwrap();
        let request = request(ReplicationExportEncoding::raw());
        let plan = RawExportPlan {
            lineage_id: state.seed.lineage_id.clone(),
            source_id: state.source_id.clone(),
            term: state.term,
            seed_digest: state.seed.canonical_digest(),
            first_commit_seq: 11,
            last_commit_seq: 12,
            previous_package_digest: state.last_package_digest.clone(),
            target_page_bytes: request.target_page_bytes,
            maximum_pages: request.maximum_pages,
            maximum_payload_bytes: request.maximum_payload_bytes,
        };
        drop(state);
        let required = plan
            .memory_upper_bound_for_encoding(
                control.storage.store.config.max_logical_manifest_bytes,
                request.encoding,
            )
            .unwrap()
            + crate::store::export_memory_upper_bound(&plan, control.storage.store.config).unwrap();
        let calls_before = provider.generates.load(Ordering::Relaxed);
        let control_used_before = control_memory.usage().used;
        let short = SharedMemoryBudget::new(required - 1);
        let error = control
            .begin_export_with_resources(
                12,
                request,
                &control.storage.store.governor,
                &short,
                deadline(),
            )
            .unwrap_err();
        assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
        assert_eq!(provider.generates.load(Ordering::Relaxed), calls_before);
        assert!(
            fs::read_dir(control.storage.store.root().join("packages"))
                .unwrap()
                .next()
                .is_none()
        );
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(required);
        let session = control
            .begin_export_with_resources(
                12,
                request,
                &control.storage.store.governor,
                &exact,
                deadline(),
            )
            .unwrap()
            .unwrap();
        drop(session);
        assert_eq!(provider.generates.load(Ordering::Relaxed), calls_before);
        assert_eq!(exact.usage().used, 0);
        assert_eq!(control_memory.usage().used, control_used_before);
    }

    #[test]
    fn no_work_invalid_range_and_poisoned_stream_never_advance_source() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let provider = Arc::new(Provider::default());
        let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
        let store = open_store(root.path(), provider.clone(), memory.clone());
        let control = EncryptedSourceControl::initialize(
            store.clone(),
            vec![KEY_ID.into()],
            Digest::blake3(b"source-owned-export-hook-snapshot"),
            seed(),
            deadline(),
        )
        .unwrap();
        assert_eq!(provider.generates.load(Ordering::Relaxed), 1);

        assert!(
            control
                .begin_export(10, request(ReplicationExportEncoding::raw()), deadline())
                .unwrap()
                .is_none()
        );
        let invalid = EncryptedReplicationExportRequest {
            last_commit_seq: Some(10),
            ..request(ReplicationExportEncoding::raw())
        };
        assert_eq!(
            control
                .begin_export(12, invalid, deadline())
                .unwrap_err()
                .code,
            "REPLICATION_EXPORT_RANGE"
        );
        assert_eq!(provider.generates.load(Ordering::Relaxed), 1);

        let foreign = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let foreign_memory = SharedMemoryBudget::new(1024 * 1024);
        let (foreign, observer) = foreign
            .observe_operation(
                &foreign_memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1024 * 1024,
                    maximum_metadata_operations: 1024,
                },
                deadline(),
            )
            .unwrap();
        assert_eq!(
            control
                .begin_export_with_io(
                    12,
                    request(ReplicationExportEncoding::raw()),
                    &foreign,
                    deadline(),
                )
                .unwrap_err()
                .code,
            "IO_OPERATION_DOMAIN"
        );
        assert_eq!(observer.seal().unwrap().completed_data_bytes, 0);
        assert_eq!(provider.generates.load(Ordering::Relaxed), 1);

        let mut poisoned = control
            .begin_export(12, request(ReplicationExportEncoding::raw()), deadline())
            .unwrap()
            .unwrap();
        assert_eq!(
            poisoned
                .push_authenticated_record(12, b"out-of-order")
                .unwrap_err()
                .code,
            "REPLICATION_EXPORT_SEQUENCE"
        );
        assert_eq!(
            poisoned.finish().unwrap_err().code,
            "REPLICATION_EXPORT_COVERAGE"
        );
        assert_eq!(control.state().unwrap().exported_head, 10);
        assert_eq!(control.runtime.lock().unwrap().catalog.entries, 0);
        assert_eq!(provider.generates.load(Ordering::Relaxed), 1);
        assert_eq!(
            fs::read_dir(root.path().join("packages")).unwrap().count(),
            0
        );

        let mut retry = control
            .begin_export(12, request(ReplicationExportEncoding::raw()), deadline())
            .unwrap()
            .unwrap();
        retry.push_authenticated_record(11, b"retry-11").unwrap();
        retry.push_authenticated_record(12, b"retry-12").unwrap();
        retry.finish().unwrap();
        assert_eq!(control.state().unwrap().exported_head, 12);
        drop(control);
        drop(store);
        assert_eq!(memory.usage().used, 0);
    }
}
