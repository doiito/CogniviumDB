use std::ops::Deref;
use std::sync::Arc;

use cognivium_common::{Deadline, Digest, MemoryReservation, Result, StableError};
use cognivium_replication_api::{
    ReplicaId, ReplicationAcknowledgement, ReplicationRetentionState, ReplicationSourceState,
    RetentionAdmission,
};
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor,
    stream_io::{GovernedReader, GovernedWriter},
};

use super::{
    ControlCursor, ControlFile, ControlRuntime, ControlStorage, EncryptedSourceControl,
    PublishFailure, ResidentCatalog, control_scratch_bytes, corrupt, lock_error,
    publication_uncertain, recovery_required,
};
use crate::control_model::{EncryptedRetentionHead, FixedControlRole, fixed_control_identity};
use crate::framed_object::{FramedObjectBinding, FramedObjectWriter, open_fixed_object};
use crate::io;

pub(crate) const RETENTION_FILE: &str = "RETENTION.head.enc";
pub(crate) const RETENTION_INITIAL_FILE: &str = "RETENTION.init";
pub(crate) const RETENTION_NEXT_FILE: &str = "RETENTION.next";

struct ResidentRetentionHead {
    head: EncryptedRetentionHead,
    source: ControlFile,
    key_id: String,
    _memory: MemoryReservation,
}

const _: () = assert!(
    size_of::<ResidentRetentionHead>() + 2 * size_of::<usize>()
        < super::CONTROL_MEMORY_ENVELOPE_BYTES
);

#[derive(Clone)]
pub struct EncryptedRetentionStateHandle(Arc<ResidentRetentionHead>);

impl std::fmt::Debug for EncryptedRetentionStateHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedRetentionStateHandle")
            .field("revision", &self.0.head.state().revision)
            .field("replicas", &self.0.head.state().replicas.len())
            .field("binding", &self.0.source.binding)
            .field("key_id_bytes", &self.0.key_id.len())
            .finish_non_exhaustive()
    }
}

impl Deref for EncryptedRetentionStateHandle {
    type Target = ReplicationRetentionState;

    fn deref(&self) -> &Self::Target {
        self.0.head.state()
    }
}

impl EncryptedRetentionStateHandle {
    pub(super) fn head(&self) -> &EncryptedRetentionHead {
        &self.0.head
    }

    pub(super) fn binding(&self) -> FramedObjectBinding {
        self.0.source.binding
    }

    pub(super) fn key_id(&self) -> &str {
        &self.0.key_id
    }

    pub(super) fn physical_source(&self) -> &ControlFile {
        &self.0.source
    }

    #[cfg(test)]
    pub(super) fn source_for_test(&self) -> &ControlFile {
        &self.0.source
    }
}

impl EncryptedSourceControl {
    pub fn retention_state(&self) -> Result<EncryptedRetentionStateHandle> {
        let runtime = self.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        runtime
            .retention
            .clone()
            .ok_or_else(retention_not_configured)
    }

    pub fn register_replica(
        &self,
        replica: ReplicaId,
        requested: Deadline,
    ) -> Result<RetentionAdmission> {
        self.register_replica_using(replica, None, requested)
    }

    pub fn register_replica_with_io(
        &self,
        replica: ReplicaId,
        operation_io: &DeviceIoGovernor,
        requested: Deadline,
    ) -> Result<RetentionAdmission> {
        self.register_replica_using(replica, Some(operation_io), requested)
    }

    fn register_replica_using(
        &self,
        replica: ReplicaId,
        operation_io: Option<&DeviceIoGovernor>,
        requested: Deadline,
    ) -> Result<RetentionAdmission> {
        let _operation = self.runtime.operation.lock().map_err(lock_error)?;
        let mut runtime = self.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        let (governor, deadline) = match operation_io {
            Some(operation_io) => self
                .storage
                .write_operation_with_io(operation_io, requested)?,
            None => self.storage.write_operation(requested)?,
        };
        let source = &runtime.state.0.head;
        match runtime.retention.as_ref() {
            Some(current) => {
                let mut state = current.0.head.state().clone();
                let aligned = state.align_source(source.state())?;
                let registered = state.register(replica)?;
                let admission = if aligned == RetentionAdmission::Installed
                    || registered == RetentionAdmission::Installed
                {
                    RetentionAdmission::Installed
                } else {
                    RetentionAdmission::AlreadyInstalled
                };
                self.publish_retention_update_locked(
                    &mut runtime,
                    state,
                    admission,
                    &governor,
                    deadline,
                )
            }
            None => {
                let mut state = ReplicationRetentionState::new(source.state())?;
                let admission = state.register(replica)?;
                let head = EncryptedRetentionHead::from_state(
                    self.storage.store.database_id,
                    self.storage.store.security_domain,
                    source,
                    state,
                    1,
                    self.storage.store.config,
                )?;
                let reservation = self.storage.reserve_resident()?;
                let binding = match self
                    .storage
                    .publish_retention_initial(&head, &governor, deadline)
                {
                    Ok(binding) => binding,
                    Err(failure) => {
                        runtime.recovery_required |= failure.uncertain;
                        return Err(failure.error);
                    }
                };
                runtime.retention = Some(self.storage.resident_retention(
                    head,
                    binding,
                    self.storage.store.active_key_id.clone(),
                    reservation,
                ));
                Ok(admission)
            }
        }
    }

    pub fn acknowledge_replica(
        &self,
        acknowledgement: ReplicationAcknowledgement,
        requested: Deadline,
    ) -> Result<RetentionAdmission> {
        self.acknowledge_replica_using(acknowledgement, None, requested)
    }

    pub fn acknowledge_replica_with_io(
        &self,
        acknowledgement: ReplicationAcknowledgement,
        operation_io: &DeviceIoGovernor,
        requested: Deadline,
    ) -> Result<RetentionAdmission> {
        self.acknowledge_replica_using(acknowledgement, Some(operation_io), requested)
    }

    fn acknowledge_replica_using(
        &self,
        acknowledgement: ReplicationAcknowledgement,
        operation_io: Option<&DeviceIoGovernor>,
        requested: Deadline,
    ) -> Result<RetentionAdmission> {
        let _operation = self.runtime.operation.lock().map_err(lock_error)?;
        let mut runtime = self.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        let current = runtime
            .retention
            .as_ref()
            .ok_or_else(retention_not_configured)?;
        let source = &runtime.state.0.head;
        let authoritative = authoritative_digest(
            &runtime.state.0.head,
            &runtime.catalog,
            acknowledgement.installed_head,
        )?;
        let mut state = current.0.head.state().clone();
        state.align_source(source.state())?;
        let admission = state.acknowledge(source.state(), acknowledgement, &authoritative)?;
        let (governor, deadline) = match operation_io {
            Some(operation_io) => self
                .storage
                .write_operation_with_io(operation_io, requested)?,
            None => self.storage.write_operation(requested)?,
        };
        self.publish_retention_update_locked(&mut runtime, state, admission, &governor, deadline)
    }

    pub(super) fn align_retention_locked(
        &self,
        runtime: &mut ControlRuntime,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<()> {
        let Some(current) = runtime.retention.as_ref() else {
            return Ok(());
        };
        let mut state = current.0.head.state().clone();
        let admission = state.align_source(runtime.state.0.head.state())?;
        self.publish_retention_update_locked(runtime, state, admission, governor, deadline)?;
        Ok(())
    }

    fn publish_retention_update_locked(
        &self,
        runtime: &mut ControlRuntime,
        state: ReplicationRetentionState,
        admission: RetentionAdmission,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<RetentionAdmission> {
        let current = runtime
            .retention
            .as_ref()
            .ok_or_else(retention_not_configured)?;
        let source = &runtime.state.0.head;
        let source_is_current =
            current.0.head.source_state_digest() == &source.state().canonical_digest();
        if admission == RetentionAdmission::AlreadyInstalled && source_is_current {
            return Ok(admission);
        }
        let next_revision = current
            .0
            .head
            .control_revision()
            .checked_add(1)
            .ok_or_else(|| corrupt("encrypted replication retention revision overflows"))?;
        let head = EncryptedRetentionHead::from_state(
            self.storage.store.database_id,
            self.storage.store.security_domain,
            source,
            state,
            next_revision,
            self.storage.store.config,
        )?;
        let reservation = self.storage.reserve_resident()?;
        let binding = match self
            .storage
            .publish_retention_replace(&head, governor, deadline)
        {
            Ok(binding) => binding,
            Err(failure) => {
                runtime.recovery_required |= failure.uncertain;
                return Err(failure.error);
            }
        };
        runtime.retention = Some(self.storage.resident_retention(
            head,
            binding,
            self.storage.store.active_key_id.clone(),
            reservation,
        ));
        Ok(admission)
    }
}

impl ControlStorage {
    pub(super) fn load_retention(
        &self,
        source: &crate::control_model::EncryptedSourceHead,
        catalog: &ResidentCatalog,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<Option<EncryptedRetentionStateHandle>> {
        self.load_retention_inner(source, catalog, governor, deadline, true)
    }

    pub(super) fn load_retention_read_only(
        &self,
        source: &crate::control_model::EncryptedSourceHead,
        catalog: &ResidentCatalog,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<Option<EncryptedRetentionStateHandle>> {
        self.load_retention_inner(source, catalog, governor, deadline, false)
    }

    fn load_retention_inner(
        &self,
        source: &crate::control_model::EncryptedSourceHead,
        catalog: &ResidentCatalog,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
        allow_repair: bool,
    ) -> Result<Option<EncryptedRetentionStateHandle>> {
        if !io::private_regular_exists(
            &self.store.root().join(RETENTION_FILE),
            governor,
            self.store.context,
            deadline,
        )? {
            return Ok(None);
        }
        let reservation = self.reserve_resident()?;
        let file = io::open_regular_read(
            &self.store.root().join(RETENTION_FILE),
            governor,
            self.store.context,
            deadline,
        )?;
        let reader = GovernedReader::with_deadline(
            ControlCursor::new(&file),
            governor.clone(),
            self.store.context,
            deadline,
        );
        let mut allowed = [""; super::MAX_ALLOWED_KEY_IDS];
        let allowed = self.fill_allowed(&mut allowed)?;
        let opened = open_fixed_object(
            reader,
            self.store.provider.as_ref(),
            allowed,
            self.store.config.max_allowed_key_ids,
            fixed_control_identity(
                self.store.database_id,
                self.store.security_domain,
                FixedControlRole::RetentionHead,
            )?,
            self.store.config.max_control_bytes,
            &self.store.memory,
        )?;
        let mut head = EncryptedRetentionHead::decode_canonical_unbound(
            opened.plaintext(),
            self.store.database_id,
            self.store.security_domain,
            self.store.config,
        )?;
        require_source_binding(&head, source, catalog)?;
        let binding = opened.binding();
        let mut key_id = opened.key_id().to_owned();
        drop(opened);
        let mut physical_source = ControlFile::new(file, binding);
        let requires_recovery = head.state().source_id != source.state().source_id
            || head.state().term != source.state().term
            || head.retained_through() != source.retained_through();
        let source_binding_lags = head.source_state_digest() != &source.state().canonical_digest();
        if !allow_repair && requires_recovery {
            return Err(corrupt(
                "encrypted replication retention requires writable recovery",
            ));
        }
        if allow_repair && (requires_recovery || source_binding_lags) {
            let mut state = head.state().clone();
            state.align_source(source.state())?;
            head = EncryptedRetentionHead::from_state(
                self.store.database_id,
                self.store.security_domain,
                source,
                state,
                head.control_revision()
                    .checked_add(1)
                    .ok_or_else(|| corrupt("encrypted replication retention revision overflows"))?,
                self.store.config,
            )?;
            physical_source = match self.publish_retention_replace(&head, governor, deadline) {
                Ok(binding) => binding,
                Err(failure) if failure.uncertain => return Err(recovery_required()),
                Err(failure) => return Err(failure.error),
            };
            key_id = self.store.active_key_id.clone();
        }
        Ok(Some(self.resident_retention(
            head,
            physical_source,
            key_id,
            reservation,
        )))
    }

    pub(super) fn resident_retention(
        &self,
        head: EncryptedRetentionHead,
        source: ControlFile,
        key_id: String,
        reservation: MemoryReservation,
    ) -> EncryptedRetentionStateHandle {
        EncryptedRetentionStateHandle(Arc::new(ResidentRetentionHead {
            head,
            source,
            key_id,
            _memory: reservation,
        }))
    }

    fn publish_retention_initial(
        &self,
        head: &EncryptedRetentionHead,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> std::result::Result<ControlFile, PublishFailure> {
        let temporary = self.store.root().join(RETENTION_INITIAL_FILE);
        let target = self.store.root().join(RETENTION_FILE);
        let (binding, _capacity) = self
            .write_retention_head(&temporary, head, governor, deadline)
            .map_err(PublishFailure::stable)?;
        if let Err(error) = crate::fault::process_fault("retention_head_file_sync") {
            let _ = io::remove_private_regular(&temporary, governor, self.store.context, deadline);
            return Err(PublishFailure::stable(error));
        }
        let renamed = match io::rename_no_replace(
            &temporary,
            &target,
            governor,
            self.store.context,
            deadline,
        ) {
            Ok(renamed) => renamed,
            Err(error) => {
                let _ =
                    io::remove_private_regular(&temporary, governor, self.store.context, deadline);
                return Err(PublishFailure::stable(error));
            }
        };
        if !renamed {
            let _ = io::remove_private_regular(&temporary, governor, self.store.context, deadline);
            return Err(PublishFailure::stable(StableError::new(
                "REPLICATION_RETENTION_CONFLICT",
                "encrypted replication retention was initialized concurrently",
            )));
        }
        crate::fault::process_fault("retention_head_initial_replace")
            .map_err(PublishFailure::uncertain)?;
        io::sync_directory(self.store.root(), governor, self.store.context, deadline)
            .map_err(|error| PublishFailure::uncertain(publication_uncertain(error)))?;
        crate::fault::process_fault("retention_head_initial_root_sync")
            .map_err(PublishFailure::uncertain)?;
        Ok(binding)
    }

    fn publish_retention_replace(
        &self,
        head: &EncryptedRetentionHead,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> std::result::Result<ControlFile, PublishFailure> {
        let capacity = self
            .reserve_capacity(governor, deadline)
            .map_err(PublishFailure::stable)?;
        self.publish_retention_replace_with_capacity(head, governor, capacity, deadline)
    }

    pub(super) fn publish_retention_replace_with_capacity(
        &self,
        head: &EncryptedRetentionHead,
        governor: &DeviceIoGovernor,
        _capacity: DeviceCapacityPermit,
        deadline: Deadline,
    ) -> std::result::Result<ControlFile, PublishFailure> {
        let temporary = self.store.root().join(RETENTION_NEXT_FILE);
        let target = self.store.root().join(RETENTION_FILE);
        let _ = io::remove_private_regular(&temporary, governor, self.store.context, deadline)
            .map_err(PublishFailure::stable)?;
        let binding = self
            .write_retention_head_pre_admitted(&temporary, head, governor, deadline)
            .map_err(PublishFailure::stable)?;
        if let Err(error) = crate::fault::process_fault("retention_head_file_sync") {
            let _ = io::remove_private_regular(&temporary, governor, self.store.context, deadline);
            return Err(PublishFailure::stable(error));
        }
        if let Err(error) =
            io::rename_replace(&temporary, &target, governor, self.store.context, deadline)
        {
            let _ = io::remove_private_regular(&temporary, governor, self.store.context, deadline);
            return Err(PublishFailure::stable(error));
        }
        crate::fault::process_fault("retention_head_replace").map_err(PublishFailure::uncertain)?;
        io::sync_directory(self.store.root(), governor, self.store.context, deadline)
            .map_err(|error| PublishFailure::uncertain(publication_uncertain(error)))?;
        crate::fault::process_fault("retention_head_root_sync")
            .map_err(PublishFailure::uncertain)?;
        Ok(binding)
    }

    fn write_retention_head(
        &self,
        path: &std::path::Path,
        head: &EncryptedRetentionHead,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<(
        ControlFile,
        cognivium_resource_governor::DeviceCapacityPermit,
    )> {
        let capacity = self.reserve_capacity(governor, deadline)?;
        let binding = self.write_retention_head_pre_admitted(path, head, governor, deadline)?;
        Ok((binding, capacity))
    }

    fn write_retention_head_pre_admitted(
        &self,
        path: &std::path::Path,
        head: &EncryptedRetentionHead,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<ControlFile> {
        let _scratch = self
            .store
            .memory
            .reserve(control_scratch_bytes(self.store.config.max_control_bytes)?)?;
        let bytes = head.canonical_bytes(self.store.config)?;
        let result = (|| {
            let file =
                io::create_new_read_write_file(path, governor, self.store.context, deadline)?;
            let governed =
                GovernedWriter::with_deadline(file, governor.clone(), self.store.context, deadline);
            let mut writer = FramedObjectWriter::new(
                governed,
                self.store.provider.as_ref(),
                &self.store.active_key_id,
                fixed_control_identity(
                    self.store.database_id,
                    self.store.security_domain,
                    FixedControlRole::RetentionHead,
                )?,
                self.store.config.max_control_bytes,
                &self.store.memory,
            )?;
            crate::fault::process_fault("retention_head_kms")?;
            writer.write(&bytes)?;
            crate::fault::process_fault("retention_head_write")?;
            let (file, binding) = writer.finish(|file| {
                io::sync_file(file.as_inner(), governor, self.store.context, deadline)
            })?;
            if binding.logical_bytes != bytes.len() as u64
                || binding.logical_digest != *blake3::hash(&bytes).as_bytes()
            {
                return Err(corrupt(
                    "encrypted replication retention head binding is inconsistent",
                ));
            }
            Ok(ControlFile::new(file.into_inner(), binding))
        })();
        match result {
            Ok(binding) => Ok(binding),
            Err(error) => {
                let _ = io::remove_private_regular(path, governor, self.store.context, deadline);
                Err(error)
            }
        }
    }
}

fn require_source_binding(
    retention: &EncryptedRetentionHead,
    source: &crate::control_model::EncryptedSourceHead,
    catalog: &ResidentCatalog,
) -> Result<()> {
    let source_state = source.state();
    source_state.validate()?;
    let state = retention.state();
    let digest = retention.source_state_digest();
    let initial = ReplicationSourceState::from_seed(source_state.seed.clone())?;
    let mut matched = if &initial.canonical_digest() == digest {
        Some(initial)
    } else if &source_state.canonical_digest() == digest {
        Some(source_state.clone())
    } else {
        None
    };
    let mut next = catalog.tail.as_deref();
    let mut remaining = catalog.entries;
    while matched.is_none() && remaining > 0 {
        let record = next.ok_or_else(|| {
            corrupt("encrypted replication resident catalog ended before retention proof")
        })?;
        for candidate in [
            record.entry.predecessor_source_state().clone(),
            record.entry.source_before()?,
            record.entry.source_state().clone(),
        ] {
            if &candidate.canonical_digest() == digest {
                matched = Some(candidate);
                break;
            }
        }
        next = record.previous.as_deref();
        remaining -= 1;
    }
    let bound = matched.ok_or_else(|| {
        corrupt("encrypted replication retention source digest is not on the source chain")
    })?;
    if state.lineage_id != source_state.seed.lineage_id
        || state.seed_digest != source_state.seed.canonical_digest()
        || state.source_id != bound.source_id
        || state.term != bound.term
        || bound.exported_head > source_state.exported_head
        || bound.revision > source_state.revision
        || retention.retained_through() < source_state.seed.base_commit_seq
        || retention.retained_through() > source.retained_through()
    {
        return Err(corrupt(
            "encrypted replication retention authority is not a proven source prefix",
        ));
    }
    match state.reclamation_floor()? {
        Some(floor) if retention.retained_through() <= floor => {}
        None if retention.retained_through() == source.retained_through() => {}
        _ => {
            return Err(corrupt(
                "encrypted replication retention floor lacks acknowledgement proof",
            ));
        }
    }
    Ok(())
}

fn authoritative_digest(
    source_head: &crate::control_model::EncryptedSourceHead,
    catalog: &ResidentCatalog,
    installed_head: u64,
) -> Result<Digest> {
    let source = source_head.state();
    if installed_head < source_head.retained_through() {
        return Err(StableError::new(
            "REPLICATION_RESEED_REQUIRED",
            "replication acknowledgement is below the retained source boundary",
        ));
    }
    if installed_head == source.seed.base_commit_seq
        && source_head.retained_through() == source.seed.base_commit_seq
    {
        return Ok(source.seed.canonical_digest());
    }
    let mut found = None;
    let mut next = catalog.tail.as_deref();
    let mut remaining = catalog.entries;
    while remaining > 0 {
        let record = next.ok_or_else(|| {
            corrupt("encrypted replication resident catalog ended before its declared count")
        })?;
        if record.entry.reference().batch().last_commit_seq == installed_head {
            if found.is_some() {
                return Err(corrupt(
                    "encrypted replication catalog contains duplicate acknowledgement heads",
                ));
            }
            found = Some(record.entry.reference().batch().package_digest.clone());
        }
        next = record.previous.as_deref();
        remaining -= 1;
    }
    found.ok_or_else(|| {
        StableError::new(
            "REPLICATION_ACK_PROOF_MISSING",
            "replication acknowledgement head has no retained source package",
        )
    })
}

fn retention_not_configured() -> StableError {
    StableError::new(
        "REPLICATION_RETENTION_NOT_CONFIGURED",
        "encrypted replication has no required replica set",
    )
}
