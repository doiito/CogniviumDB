use std::fmt;
use std::fs::{File, TryLockError};
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use cognivium_common::{Deadline, Digest, Result, SharedMemoryBudget, StableError};
use cognivium_envelope_crypto::{KeyProvider, ObjectIdentity, ObjectKind};
use cognivium_file_lock::{FileLockMode, OwnedFileLock};
use cognivium_replication_api::{ReplicationBatch, ReplicationPage};
use cognivium_replication_local::{
    PackageExportSink, PackageExportSinkFactory, PackageExportSinkLimits, RawExportPlan,
};
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor, IoContext, stream_io::GovernedWriter,
};
use zeroize::Zeroize;

use crate::error::{allocation, corrupt, limit};
use crate::framed_object::{
    FRAMED_OBJECT_MEMORY_HARD_BYTES, FramedObjectWriter, maximum_physical_bytes,
};
use crate::model::{EncryptedObjectDescriptor, PhysicalManifestBody, valid_key_id};
use crate::{EncryptedPackageReference, EncryptedPackageSource, EncryptedReplicationConfig, io};

mod root_owner;
pub(crate) use root_owner::{PackageRootOwner, root_owner_memory_bytes, source_busy};

pub(crate) const PACKAGES_DIRECTORY: &str = "packages";
pub(crate) const LOCK_FILE: &str = "LOCK";
pub(crate) const LOCATOR_FILE: &str = "LOCATOR";
pub(crate) const PHYSICAL_MANIFEST_FILE: &str = "PHYSICAL-MANIFEST.enc";
pub(crate) const PAYLOAD_FILE: &str = "PAYLOAD.enc";
pub(crate) const PRIVATE_MEMBERS: &[&str] = &[LOCATOR_FILE, PHYSICAL_MANIFEST_FILE, PAYLOAD_FILE];
const METADATA_MEMORY_MULTIPLIER: u64 = 3;
const EXPORT_MEMORY_ENVELOPE_BYTES: u64 = 4096;

/// Maximum logical memory admission needed to reconcile one package-store
/// namespace, including a nested staging directory batch.
pub fn minimum_package_store_open_memory_bytes(
    config: EncryptedReplicationConfig,
) -> Result<usize> {
    let config = config.validate()?;
    io::staging_reconcile_memory_bytes(config.max_staging_entries)?
        .checked_add(root_owner_memory_bytes())
        .ok_or_else(|| limit("encrypted replication store owner memory overflows"))
}

#[derive(Clone)]
pub struct EncryptedPackageStore {
    root: PathBuf,
    packages: PathBuf,
    _lock: Arc<PackageRootOwner>,
    pub(crate) governor: DeviceIoGovernor,
    pub(crate) context: IoContext,
    pub(crate) config: EncryptedReplicationConfig,
    pub(crate) provider: Arc<dyn KeyProvider>,
    pub(crate) database_id: [u8; 16],
    pub(crate) security_domain: [u8; 16],
    pub(crate) active_key_id: String,
    pub(crate) memory: SharedMemoryBudget,
    limits: PackageExportSinkLimits,
}

impl fmt::Debug for EncryptedPackageStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedPackageStore")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl EncryptedPackageStore {
    #[expect(
        clippy::too_many_arguments,
        reason = "trusted read-only cryptographic, I/O and memory capabilities stay explicit"
    )]
    pub(crate) fn open_existing_read_only(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: EncryptedReplicationConfig,
        provider: Arc<dyn KeyProvider>,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        active_key_id: String,
        memory: SharedMemoryBudget,
        requested: Deadline,
    ) -> Result<Self> {
        let config = config.validate()?;
        if database_id == [0; 16] || security_domain == [0; 16] || !valid_key_id(&active_key_id) {
            return Err(StableError::new(
                "REPLICATION_ENCRYPTED_CONFIG",
                "encrypted replication trusted identity or key is invalid",
            ));
        }
        let root = root.as_ref().to_path_buf();
        if !root.is_absolute()
            || root.parent().is_none()
            || root.as_os_str().as_encoded_bytes().len() > config.max_path_bytes
        {
            return Err(limit("encrypted replication root path exceeds its limit"));
        }
        validate_store_paths(&root, config)?;
        let deadline = governor.operation_deadline(requested)?;
        let governor = governor.capture_required_operation()?;
        let root_memory = PackageRootOwner::admit(&memory)?;
        let context = IoContext::maintenance();
        io::validate_existing_source_root(&root, &governor, context, deadline)?;
        let packages = root.join(PACKAGES_DIRECTORY);
        io::require_private_directory(&packages, &governor, context, deadline)?;
        let lock_file = io::open_regular_read(&root.join(LOCK_FILE), &governor, context, deadline)?;
        let lock = cognivium_resource_governor::stream_io::metadata_result_operation_until(
            &governor,
            context,
            deadline,
            || match OwnedFileLock::try_acquire(lock_file, FileLockMode::Shared) {
                Ok(lock) => Ok(lock),
                Err(TryLockError::WouldBlock) => Err(StableError::new(
                    "REPLICATION_ENCRYPTED_BUSY",
                    "encrypted replication package store is already open for writing",
                )),
                Err(TryLockError::Error(error)) => Err(crate::error::io_error(error)),
            },
        )?;
        let limits = PackageExportSinkLimits::new(
            config.max_logical_manifest_bytes,
            config.max_payload_bytes,
        )?;
        Ok(Self {
            root,
            packages,
            _lock: PackageRootOwner::new(lock, root_memory),
            governor,
            context,
            config,
            provider,
            database_id,
            security_domain,
            active_key_id,
            memory,
            limits,
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "trusted cryptographic, I/O and memory capabilities stay explicit"
    )]
    pub fn open(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: EncryptedReplicationConfig,
        provider: Arc<dyn KeyProvider>,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        active_key_id: String,
        memory: SharedMemoryBudget,
        requested: Deadline,
    ) -> Result<Self> {
        let config = config.validate()?;
        if database_id == [0; 16] || security_domain == [0; 16] || !valid_key_id(&active_key_id) {
            return Err(StableError::new(
                "REPLICATION_ENCRYPTED_CONFIG",
                "encrypted replication trusted identity or key is invalid",
            ));
        }
        let root = root.as_ref().to_path_buf();
        if !root.is_absolute()
            || root.parent().is_none()
            || root.as_os_str().as_encoded_bytes().len() > config.max_path_bytes
        {
            return Err(limit("encrypted replication root path exceeds its limit"));
        }
        validate_store_paths(&root, config)?;
        let deadline = governor.write_operation_deadline(requested)?;
        let governor = governor.capture_required_write_operation()?;
        let root_memory = PackageRootOwner::admit(&memory)?;
        let context = IoContext::maintenance();
        io::validate_existing_source_root(&root, &governor, context, deadline)?;
        if io::ensure_directory(&root, &governor, context, deadline)? {
            io::sync_directory(
                root.parent().ok_or_else(|| {
                    limit("encrypted replication root has no durable parent directory")
                })?,
                &governor,
                context,
                deadline,
            )?;
        }
        let packages = root.join(PACKAGES_DIRECTORY);
        if io::ensure_directory(&packages, &governor, context, deadline)? {
            io::sync_directory(&root, &governor, context, deadline)?;
        }
        let lock_file = io::open_lock_file(&root.join(LOCK_FILE), &governor, context, deadline)?;
        let lock = cognivium_resource_governor::stream_io::metadata_result_operation_until(
            &governor,
            context,
            deadline,
            || match OwnedFileLock::try_acquire(lock_file, FileLockMode::Exclusive) {
                Ok(lock) => Ok(lock),
                Err(TryLockError::WouldBlock) => Err(StableError::new(
                    "REPLICATION_ENCRYPTED_BUSY",
                    "encrypted replication package store is already open",
                )),
                Err(TryLockError::Error(error)) => Err(crate::error::io_error(error)),
            },
        )?;
        io::sync_file(lock.as_file(), &governor, context, deadline)?;
        io::sync_directory(&root, &governor, context, deadline)?;
        io::reconcile_private_staging(
            &packages,
            PRIVATE_MEMBERS,
            io::StagingReconcileLimits::new(
                config.max_reference_entries,
                config.max_staging_entries,
            ),
            &governor,
            context,
            &memory,
            deadline,
        )?;
        let limits = PackageExportSinkLimits::new(
            config.max_logical_manifest_bytes,
            config.max_payload_bytes,
        )?;
        Ok(Self {
            root,
            packages,
            _lock: PackageRootOwner::new(lock, root_memory),
            governor,
            context,
            config,
            provider,
            database_id,
            security_domain,
            active_key_id,
            memory,
            limits,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn root_owner(&self) -> Arc<PackageRootOwner> {
        self._lock.clone()
    }

    /// Clone this durable store under a fresh write-operation account from
    /// the same device domain. Long-lived Engine owners use this to avoid
    /// reusing the bounded bootstrap/open account for a later initialization.
    pub fn with_write_operation(&self, operation_io: &DeviceIoGovernor) -> Result<Self> {
        if !self.governor.shares_domain(operation_io) {
            return Err(StableError::new(
                "IO_OPERATION_DOMAIN",
                "encrypted replication I/O account belongs to another device domain",
            ));
        }
        let mut store = self.clone();
        store.governor = operation_io.capture_required_write_operation()?;
        Ok(store)
    }

    pub(crate) fn require_source_root_members(
        &self,
        configured: bool,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<()> {
        io::require_source_root_members(&self.root, configured, governor, self.context, deadline)
    }

    pub fn export_session(&self, requested: Deadline) -> Result<EncryptedPackageExportSession> {
        let deadline = self.governor.write_operation_deadline(requested)?;
        let captured = self.governor.capture_required_write_operation()?;
        let mut store = self.clone();
        store.governor = captured;
        Ok(EncryptedPackageExportSession {
            store,
            deadline,
            slot: Arc::new(Mutex::new(PublicationSlot::Ready)),
        })
    }

    pub fn package_source(
        &self,
        references: Vec<EncryptedPackageReference>,
        allowed_key_ids: Vec<String>,
        requested: Deadline,
    ) -> Result<EncryptedPackageSource> {
        let deadline = self.governor.operation_deadline(requested)?;
        let captured = self.governor.capture_required_operation()?;
        let mut store = self.clone();
        store.governor = captured;
        EncryptedPackageSource::new(store, references, allowed_key_ids, deadline)
    }

    pub(crate) fn package_path(&self, reference: &EncryptedPackageReference) -> PathBuf {
        self.packages.join(reference.directory_name())
    }
}

pub(crate) fn validate_store_paths(root: &Path, config: EncryptedReplicationConfig) -> Result<()> {
    let final_name = format!("p-{}-r-{}", "0".repeat(64), "0".repeat(64));
    let longest = root
        .join(PACKAGES_DIRECTORY)
        .join(final_name)
        .join(PHYSICAL_MANIFEST_FILE);
    if longest.as_os_str().as_encoded_bytes().len() > config.max_path_bytes {
        return Err(limit(
            "encrypted replication package member path exceeds its limit",
        ));
    }
    Ok(())
}

#[derive(Debug)]
enum PublicationSlot {
    Ready,
    Active,
    Published(Option<Box<EncryptedPackagePublication>>),
    Failed,
    Taken,
}

#[derive(Clone)]
pub struct EncryptedPackageExportSession {
    store: EncryptedPackageStore,
    deadline: Deadline,
    slot: Arc<Mutex<PublicationSlot>>,
}

impl fmt::Debug for EncryptedPackageExportSession {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedPackageExportSession")
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl EncryptedPackageExportSession {
    pub fn take_publication(
        &self,
        expected_batch: &ReplicationBatch,
    ) -> Result<EncryptedPackagePublication> {
        self.deadline.check()?;
        let mut slot = self.slot.lock().map_err(|_| slot_error())?;
        let PublicationSlot::Published(publication) = &mut *slot else {
            return Err(slot_error());
        };
        let value = *publication.take().ok_or_else(slot_error)?;
        if value.reference.batch() != expected_batch {
            *slot = PublicationSlot::Failed;
            return Err(corrupt(
                "encrypted replication publication differs from exported batch",
            ));
        }
        *slot = PublicationSlot::Taken;
        Ok(value)
    }
}

impl PackageExportSinkFactory for EncryptedPackageExportSession {
    fn limits(&self) -> PackageExportSinkLimits {
        self.store.limits
    }

    fn begin_export_sink(&self, plan: &RawExportPlan) -> Result<Box<dyn PackageExportSink>> {
        self.deadline.check()?;
        let mut activation = SlotActivation::new(self.slot.clone())?;
        let sink = EncryptedPackageSink::begin(
            self.store.clone(),
            self.deadline,
            plan,
            self.slot.clone(),
        )?;
        activation.complete();
        Ok(Box::new(sink))
    }
}

struct SlotActivation {
    slot: Arc<Mutex<PublicationSlot>>,
    active: bool,
}

impl SlotActivation {
    fn new(slot: Arc<Mutex<PublicationSlot>>) -> Result<Self> {
        let mut state = slot.lock().map_err(|_| slot_error())?;
        if !matches!(*state, PublicationSlot::Ready) {
            return Err(slot_error());
        }
        *state = PublicationSlot::Active;
        drop(state);
        Ok(Self { slot, active: true })
    }

    fn complete(&mut self) {
        self.active = false;
    }
}

impl Drop for SlotActivation {
    fn drop(&mut self) {
        if self.active {
            set_failed(&self.slot);
        }
    }
}

#[derive(Clone)]
pub struct EncryptedPackagePublication {
    reference: EncryptedPackageReference,
    payload_physical_bytes: u64,
    manifest_physical_bytes: u64,
    reserved_capacity_bytes: u64,
}

impl fmt::Debug for EncryptedPackagePublication {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedPackagePublication")
            .field("payload_physical_bytes", &self.payload_physical_bytes)
            .field("manifest_physical_bytes", &self.manifest_physical_bytes)
            .field("reserved_capacity_bytes", &self.reserved_capacity_bytes)
            .finish_non_exhaustive()
    }
}

impl EncryptedPackagePublication {
    pub fn reference(&self) -> &EncryptedPackageReference {
        &self.reference
    }

    pub const fn payload_physical_bytes(&self) -> u64 {
        self.payload_physical_bytes
    }

    pub const fn manifest_physical_bytes(&self) -> u64 {
        self.manifest_physical_bytes
    }

    pub const fn reserved_capacity_bytes(&self) -> u64 {
        self.reserved_capacity_bytes
    }
}

type GovernedFile = GovernedWriter<File>;

struct EncryptedPackageSink {
    store: EncryptedPackageStore,
    deadline: Deadline,
    slot: Arc<Mutex<PublicationSlot>>,
    staging: PathBuf,
    payload: Option<FramedObjectWriter<GovernedFile>>,
    payload_identity: ObjectIdentity,
    logical_hasher: blake3::Hasher,
    logical_bytes: u64,
    pages: Vec<ReplicationPage>,
    memory: SharedMemoryBudget,
    _capacity: DeviceCapacityPermit,
    reserved_capacity_bytes: u64,
    renamed: bool,
    completed: bool,
}

impl fmt::Debug for EncryptedPackageSink {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EncryptedPackageSink")
            .field("logical_bytes", &self.logical_bytes)
            .field("pages", &self.pages.len())
            .field("renamed", &self.renamed)
            .finish_non_exhaustive()
    }
}

impl EncryptedPackageSink {
    fn begin(
        store: EncryptedPackageStore,
        deadline: Deadline,
        plan: &RawExportPlan,
        slot: Arc<Mutex<PublicationSlot>>,
    ) -> Result<Self> {
        deadline.check()?;
        let memory_bytes = export_memory_upper_bound(plan, store.config)?;
        let reservation = store.memory.reserve(memory_bytes)?;
        let memory = reservation.into_prepaid_budget();
        let mut pages = Vec::new();
        pages
            .try_reserve_exact(plan.maximum_pages)
            .map_err(|_| allocation("encrypted replication page directory allocation failed"))?;
        if pages.capacity() > plan.maximum_pages {
            return Err(allocation(
                "encrypted replication page directory exceeded its admission",
            ));
        }
        let filesystem = io::capacity(&store.packages, &store.governor, store.context, deadline)?;
        let requested = capacity_upper_bound(plan, store.config, filesystem.allocation_unit_bytes)?;
        let capacity = store.governor.reserve_capacity(
            filesystem.available_bytes,
            requested,
            store.config.capacity_emergency_reserve_bytes,
        )?;
        let staging = store.packages.join(private_stage_name()?);
        io::create_directory(&staging, &store.governor, store.context, deadline)?;
        let payload_path = staging.join(PAYLOAD_FILE);
        let result = (|| {
            let file = io::create_new_read_write_file(
                &payload_path,
                &store.governor,
                store.context,
                deadline,
            )?;
            let governed = GovernedWriter::with_deadline(
                file,
                store.governor.clone(),
                store.context,
                deadline,
            );
            let payload_identity = ObjectIdentity {
                database_id: store.database_id,
                security_domain: store.security_domain,
                object_id: random_object_id()?,
                generation: plan.last_commit_seq,
                kind: ObjectKind::Replication,
            };
            let payload = FramedObjectWriter::new(
                governed,
                store.provider.as_ref(),
                &store.active_key_id,
                payload_identity,
                plan.maximum_payload_bytes,
                &memory,
            )?;
            Ok((payload, payload_identity))
        })();
        let (payload, payload_identity) = match result {
            Ok(value) => value,
            Err(error) => {
                io::cleanup_private(&staging, PRIVATE_MEMBERS, &store.governor, store.context);
                return Err(error);
            }
        };
        Ok(Self {
            store,
            deadline,
            slot,
            staging,
            payload: Some(payload),
            payload_identity,
            logical_hasher: blake3::Hasher::new(),
            logical_bytes: 0,
            pages,
            memory,
            _capacity: capacity,
            reserved_capacity_bytes: requested,
            renamed: false,
            completed: false,
        })
    }

    fn publish_inner(&mut self, batch: &ReplicationBatch) -> Result<EncryptedPackagePublication> {
        self.deadline.check()?;
        batch.validate()?;
        let logical_digest =
            Digest::from_blake3_bytes(*self.logical_hasher.clone().finalize().as_bytes());
        if batch.payload_bytes != self.logical_bytes
            || batch.payload_digest != logical_digest
            || batch.pages != self.pages
        {
            return Err(corrupt(
                "encrypted replication staged payload differs from logical batch",
            ));
        }
        let payload = self
            .payload
            .take()
            .ok_or_else(|| corrupt("encrypted replication payload was finalized twice"))?;
        let governor = self.store.governor.clone();
        let context = self.store.context;
        let deadline = self.deadline;
        let (_, payload_binding) = payload.finish(|file| {
            io::sync_file(file.as_inner(), &governor, context, deadline)?;
            crate::fault::process_crash("payload_sync");
            Ok(())
        })?;
        crate::fault::process_crash("payload_readback");
        let payload_descriptor = EncryptedObjectDescriptor::new(
            self.payload_identity,
            self.store.active_key_id.clone(),
            payload_binding,
        )?;
        let payload_key_id = payload_descriptor.key_id().to_owned();

        let manifest_charge = metadata_charge(self.store.config.max_physical_manifest_bytes)?;
        let _manifest_memory = self.memory.reserve(manifest_charge)?;
        let manifest = PhysicalManifestBody::new(
            self.store.database_id,
            self.store.security_domain,
            batch.clone(),
            payload_descriptor,
        )?;
        let manifest_bytes = manifest.canonical_bytes(
            self.store.database_id,
            self.store.security_domain,
            &[self.store.active_key_id.as_str()],
            self.store.config,
        )?;
        let manifest_identity = ObjectIdentity {
            database_id: self.store.database_id,
            security_domain: self.store.security_domain,
            object_id: random_object_id()?,
            generation: batch.last_commit_seq,
            kind: ObjectKind::Replication,
        };
        let manifest_file = io::create_new_read_write_file(
            &self.staging.join(PHYSICAL_MANIFEST_FILE),
            &self.store.governor,
            self.store.context,
            self.deadline,
        )?;
        let governed = GovernedWriter::with_deadline(
            manifest_file,
            self.store.governor.clone(),
            self.store.context,
            self.deadline,
        );
        let mut manifest_writer = FramedObjectWriter::new(
            governed,
            self.store.provider.as_ref(),
            &self.store.active_key_id,
            manifest_identity,
            self.store.config.max_physical_manifest_bytes,
            &self.memory,
        )?;
        crate::fault::process_crash("manifest_kms");
        manifest_writer.write(&manifest_bytes)?;
        crate::fault::process_crash("manifest_write");
        let governor = self.store.governor.clone();
        let (_, manifest_binding) = manifest_writer.finish(|file| {
            io::sync_file(file.as_inner(), &governor, context, deadline)?;
            crate::fault::process_crash("manifest_sync");
            Ok(())
        })?;
        crate::fault::process_crash("manifest_readback");
        if manifest_binding.logical_bytes != manifest_bytes.len() as u64
            || manifest_binding.logical_digest != *blake3::hash(&manifest_bytes).as_bytes()
        {
            return Err(corrupt(
                "encrypted replication manifest binding differs from canonical bytes",
            ));
        }
        let manifest_descriptor = EncryptedObjectDescriptor::new(
            manifest_identity,
            self.store.active_key_id.clone(),
            manifest_binding,
        )?;
        drop(manifest_bytes);
        drop(manifest);
        drop(_manifest_memory);

        let locator_charge = metadata_charge(self.store.config.max_locator_bytes)?;
        let _locator_memory = self.memory.reserve(locator_charge)?;
        let reference = EncryptedPackageReference::new(
            self.store.database_id,
            self.store.security_domain,
            batch.clone(),
            manifest_descriptor,
            payload_key_id,
            &[self.store.active_key_id.as_str()],
            self.store.config,
        )?;
        let mut locator_bytes = reference.canonical_bytes(self.store.config)?;
        let locator_file = io::create_new_write_file(
            &self.staging.join(LOCATOR_FILE),
            &self.store.governor,
            self.store.context,
            self.deadline,
        )?;
        let mut locator_writer = GovernedWriter::with_deadline(
            locator_file,
            self.store.governor.clone(),
            self.store.context,
            self.deadline,
        );
        use std::io::Write as _;
        locator_writer
            .write_all(&locator_bytes)
            .map_err(crate::error::io_error)?;
        locator_writer.flush().map_err(crate::error::io_error)?;
        io::sync_file(
            locator_writer.as_inner(),
            &self.store.governor,
            self.store.context,
            self.deadline,
        )?;
        crate::fault::process_crash("locator_sync");
        locator_bytes.zeroize();
        drop(locator_writer);
        drop(_locator_memory);
        io::sync_directory(
            &self.staging,
            &self.store.governor,
            self.store.context,
            self.deadline,
        )?;
        crate::fault::process_crash("staging_directory_sync");
        let final_path = self.store.package_path(&reference);
        if !io::rename_no_replace(
            &self.staging,
            &final_path,
            &self.store.governor,
            self.store.context,
            self.deadline,
        )? {
            return Err(StableError::new(
                "REPLICATION_ENCRYPTED_CONFLICT",
                "encrypted replication revision already exists",
            ));
        }
        self.renamed = true;
        crate::fault::process_crash("after_rename");
        io::sync_directory(
            &self.store.packages,
            &self.store.governor,
            self.store.context,
            self.deadline,
        )?;
        crate::fault::process_crash("after_parent_sync");
        Ok(EncryptedPackagePublication {
            reference,
            payload_physical_bytes: payload_binding.physical_bytes,
            manifest_physical_bytes: manifest_binding.physical_bytes,
            reserved_capacity_bytes: self.reserved_capacity_bytes,
        })
    }
}

impl PackageExportSink for EncryptedPackageSink {
    fn write_page(&mut self, page: &ReplicationPage, encoded: &[u8]) -> Result<()> {
        self.deadline.check()?;
        if page.ordinal as usize != self.pages.len()
            || page.encoded_offset != self.logical_bytes
            || usize::try_from(page.encoded_bytes).ok() != Some(encoded.len())
        {
            return Err(corrupt(
                "encrypted replication page differs from its logical descriptor",
            ));
        }
        self.payload
            .as_mut()
            .ok_or_else(|| corrupt("encrypted replication payload is unavailable"))?
            .write(encoded)?;
        crate::fault::process_crash("payload_write");
        self.logical_hasher.update(encoded);
        self.logical_bytes = self
            .logical_bytes
            .checked_add(encoded.len() as u64)
            .ok_or_else(|| limit("encrypted replication logical payload overflows"))?;
        self.pages.push(page.clone());
        Ok(())
    }

    fn publish(mut self: Box<Self>, batch: &ReplicationBatch) -> Result<()> {
        let publication = self.publish_inner(batch)?;
        let mut slot = self.slot.lock().map_err(|_| recovery_required())?;
        if !matches!(*slot, PublicationSlot::Active) {
            return Err(recovery_required());
        }
        *slot = PublicationSlot::Published(Some(Box::new(publication)));
        self.completed = true;
        Ok(())
    }
}

impl Drop for EncryptedPackageSink {
    fn drop(&mut self) {
        self.payload.take();
        if !self.renamed {
            io::cleanup_private(
                &self.staging,
                PRIVATE_MEMBERS,
                &self.store.governor,
                self.store.context,
            );
        }
        if !self.completed {
            set_failed(&self.slot);
        }
    }
}

pub(crate) fn export_memory_upper_bound(
    plan: &RawExportPlan,
    config: EncryptedReplicationConfig,
) -> Result<usize> {
    let page_directory = (plan.maximum_pages as u64)
        .checked_mul(size_of::<ReplicationPage>() as u64)
        .ok_or_else(|| limit("encrypted replication page memory overflows"))?;
    let metadata = metadata_charge(config.max_physical_manifest_bytes)?
        .max(metadata_charge(config.max_locator_bytes)?);
    let total = (FRAMED_OBJECT_MEMORY_HARD_BYTES as u64)
        .checked_add(metadata as u64)
        .and_then(|bytes| bytes.checked_add(page_directory))
        .and_then(|bytes| bytes.checked_add(EXPORT_MEMORY_ENVELOPE_BYTES))
        .ok_or_else(|| limit("encrypted replication export memory overflows"))?;
    usize::try_from(total)
        .map_err(|_| limit("encrypted replication export memory exceeds address space"))
}

fn metadata_charge(maximum: u64) -> Result<usize> {
    let bytes = maximum
        .checked_mul(METADATA_MEMORY_MULTIPLIER)
        .ok_or_else(|| limit("encrypted replication metadata memory overflows"))?;
    usize::try_from(bytes)
        .map_err(|_| limit("encrypted replication metadata memory exceeds address space"))
}

fn capacity_upper_bound(
    plan: &RawExportPlan,
    config: EncryptedReplicationConfig,
    allocation_unit: u64,
) -> Result<u64> {
    if allocation_unit == 0 {
        return Err(limit(
            "encrypted replication filesystem allocation unit is zero",
        ));
    }
    let payload = rounded(
        maximum_physical_bytes(plan.maximum_payload_bytes)?,
        allocation_unit,
    )?;
    let manifest = rounded(
        maximum_physical_bytes(config.max_physical_manifest_bytes)?,
        allocation_unit,
    )?;
    let locator = rounded(config.max_locator_bytes, allocation_unit)?;
    payload
        .checked_add(manifest)
        .and_then(|bytes| bytes.checked_add(locator))
        .and_then(|bytes| bytes.checked_add(4_u64.checked_mul(allocation_unit)?))
        .ok_or_else(|| limit("encrypted replication capacity bound overflows"))
}

fn rounded(bytes: u64, unit: u64) -> Result<u64> {
    bytes
        .checked_add(unit - 1)
        .map(|value| value / unit)
        .and_then(|units| units.checked_mul(unit))
        .ok_or_else(|| limit("encrypted replication allocation rounding overflows"))
}

pub(crate) fn random_object_id() -> Result<[u8; 16]> {
    let mut value = [0_u8; 16];
    getrandom::fill(&mut value).map_err(|_| StableError {
        code: "REPLICATION_RANDOM_UNAVAILABLE".into(),
        message: "encrypted replication object identity randomness is unavailable".into(),
        retryable: true,
    })?;
    if value == [0; 16] {
        return Err(corrupt(
            "encrypted replication object identity is unexpectedly zero",
        ));
    }
    Ok(value)
}

fn private_stage_name() -> Result<String> {
    let bytes = random_object_id()?;
    let mut name = String::with_capacity(".stage-".len() + 32);
    name.push_str(".stage-");
    for byte in bytes {
        use std::fmt::Write as _;
        write!(&mut name, "{byte:02x}")
            .map_err(|_| allocation("encrypted replication stage name allocation failed"))?;
    }
    Ok(name)
}

fn set_failed(slot: &Arc<Mutex<PublicationSlot>>) {
    if let Ok(mut state) = slot.lock()
        && !matches!(*state, PublicationSlot::Taken)
    {
        *state = PublicationSlot::Failed;
    }
}

fn slot_error() -> StableError {
    StableError::new(
        "REPLICATION_ENCRYPTED_SESSION",
        "encrypted replication export session is unavailable",
    )
}

fn recovery_required() -> StableError {
    StableError::new(
        "RECOVERY_REQUIRED",
        "encrypted replication publication outcome requires reconciliation",
    )
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::fs;
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::path::Path;
    use std::process::Command;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use cognivium_envelope_crypto::{GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProviderError};
    use cognivium_replication_api::{LineageId, SourceId};
    use cognivium_replication_local::{
        LocalPackageStore, LocalReplicationConfig, RawExportReceipt, RawPackageExporter,
        ReplicationExportEncoding,
    };
    use cognivium_resource_governor::{DeviceIoOperationLimits, IoGovernorConfig};
    use zeroize::Zeroizing;

    use super::*;

    const KEY_ID: &str = "arn:aws:kms:local:key/encrypted-export-test";
    const PROCESS_CHILD_ROOT_ENV: &str = "COGNIVIUM_REPLICATION_ENCRYPTED_CHILD_ROOT";

    #[derive(Default)]
    struct Provider {
        generates: AtomicUsize,
        decrypts: AtomicUsize,
    }

    #[derive(Clone, Copy)]
    enum GenerateMode {
        Unavailable,
        Denied,
        WrongKeyId,
        Delayed,
    }

    struct FailingGenerateProvider {
        mode: GenerateMode,
        calls: AtomicUsize,
    }

    impl KeyProvider for FailingGenerateProvider {
        fn generate_data_key(
            &self,
            expected_key_id: &str,
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            assert_eq!(expected_key_id, KEY_ID);
            assert_eq!(context[64], ObjectKind::Replication as u8);
            self.calls.fetch_add(1, Ordering::Relaxed);
            match self.mode {
                GenerateMode::Unavailable => Err(KeyProviderError::Unavailable),
                GenerateMode::Denied => Err(KeyProviderError::AccessDenied),
                GenerateMode::WrongKeyId => GeneratedDataKey::new(
                    "arn:aws:kms:local:key/wrong".into(),
                    vec![9; 32],
                    Zeroizing::new([17; 32]),
                ),
                GenerateMode::Delayed => {
                    std::thread::sleep(Duration::from_millis(30));
                    GeneratedDataKey::new(KEY_ID.into(), vec![9; 32], Zeroizing::new([17; 32]))
                }
            }
        }

        fn decrypt_data_key(
            &self,
            _: &str,
            _: &[u8],
            _: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            panic!("failed export must not decrypt a key")
        }
    }

    impl KeyProvider for Provider {
        fn generate_data_key(
            &self,
            expected_key_id: &str,
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            assert_eq!(expected_key_id, KEY_ID);
            assert_eq!(context[64], ObjectKind::Replication as u8);
            self.generates.fetch_add(1, Ordering::Relaxed);
            GeneratedDataKey::new(KEY_ID.into(), vec![9; 32], Zeroizing::new([17; 32]))
        }

        fn decrypt_data_key(
            &self,
            expected_key_id: &str,
            encrypted_data_key: &[u8],
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            assert_eq!(expected_key_id, KEY_ID);
            assert_eq!(encrypted_data_key, [9; 32]);
            assert_eq!(context[64], ObjectKind::Replication as u8);
            self.decrypts.fetch_add(1, Ordering::Relaxed);
            Ok(Zeroizing::new([17; 32]))
        }
    }

    fn plan() -> RawExportPlan {
        RawExportPlan {
            lineage_id: LineageId::parse("encrypted-export-lineage").unwrap(),
            source_id: SourceId::parse("encrypted-export-source").unwrap(),
            term: 3,
            seed_digest: Digest::blake3(b"encrypted-export-seed"),
            first_commit_seq: 11,
            last_commit_seq: 12,
            previous_package_digest: Digest::blake3(b"encrypted-export-previous"),
            target_page_bytes: 16 * 1024,
            maximum_pages: 8,
            maximum_payload_bytes: 1024 * 1024,
        }
    }

    fn fixture(
        physical_memory_bytes: usize,
    ) -> (
        tempfile::TempDir,
        EncryptedPackageStore,
        Arc<Provider>,
        SharedMemoryBudget,
    ) {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let operation_memory = SharedMemoryBudget::new(1024 * 1024);
        let (governor, _) = governor
            .observe_operation(
                &operation_memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1024 * 1024 * 1024,
                    maximum_metadata_operations: 10_000,
                },
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        let provider = Arc::new(Provider::default());
        let physical_memory = SharedMemoryBudget::new(physical_memory_bytes);
        let store = EncryptedPackageStore::open(
            root.path(),
            governor,
            EncryptedReplicationConfig {
                max_logical_manifest_bytes: 1024 * 1024,
                max_physical_manifest_bytes: 2 * 1024 * 1024,
                max_locator_bytes: 2 * 1024 * 1024,
                max_payload_bytes: 1024 * 1024,
                capacity_emergency_reserve_bytes: 0,
                ..EncryptedReplicationConfig::default()
            },
            provider.clone(),
            [1; 16],
            [2; 16],
            KEY_ID.into(),
            physical_memory.clone(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        (root, store, provider, physical_memory)
    }

    fn open_test_store_at(
        root: &Path,
        provider: Arc<Provider>,
        physical_memory: SharedMemoryBudget,
    ) -> EncryptedPackageStore {
        try_open_test_store_at(root, provider, physical_memory).unwrap()
    }

    fn try_open_test_store_at(
        root: &Path,
        provider: Arc<Provider>,
        physical_memory: SharedMemoryBudget,
    ) -> Result<EncryptedPackageStore> {
        fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let operation_memory = SharedMemoryBudget::new(1024 * 1024);
        let (governor, _) = governor
            .observe_operation(
                &operation_memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1024 * 1024 * 1024,
                    maximum_metadata_operations: 10_000,
                },
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        EncryptedPackageStore::open(
            root,
            governor,
            EncryptedReplicationConfig {
                max_logical_manifest_bytes: 1024 * 1024,
                max_physical_manifest_bytes: 2 * 1024 * 1024,
                max_locator_bytes: 2 * 1024 * 1024,
                max_payload_bytes: 1024 * 1024,
                capacity_emergency_reserve_bytes: 0,
                ..EncryptedReplicationConfig::default()
            },
            provider,
            [1; 16],
            [2; 16],
            KEY_ID.into(),
            physical_memory,
            Deadline::after(Duration::from_secs(30)),
        )
    }

    fn make_private_directory(path: &Path) {
        fs::create_dir(path).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }

    fn make_private_file(path: &Path, bytes: &[u8]) {
        fs::write(path, bytes).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }

    #[test]
    fn store_reopen_rejects_unknown_or_linked_owner_root_members_before_mutation() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let provider = Arc::new(Provider::default());
        let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
        let store = open_test_store_at(root.path(), provider.clone(), memory.clone());
        drop(store);
        assert_eq!(memory.usage().used, 0);

        let unknown = root.path().join("UNKNOWN");
        make_private_file(&unknown, b"untrusted-owner-member");
        let error =
            try_open_test_store_at(root.path(), provider.clone(), memory.clone()).unwrap_err();
        assert_eq!(error.code, "REPLICATION_ENCRYPTED_CORRUPT");
        assert!(unknown.is_file());
        assert!(root.path().join(LOCK_FILE).is_file());
        assert!(root.path().join(PACKAGES_DIRECTORY).is_dir());
        fs::remove_file(&unknown).unwrap();

        fs::remove_dir(root.path().join(PACKAGES_DIRECTORY)).unwrap();
        symlink(root.path(), root.path().join(PACKAGES_DIRECTORY)).unwrap();
        let error = try_open_test_store_at(root.path(), provider, memory.clone()).unwrap_err();
        assert_eq!(error.code, "REPLICATION_ENCRYPTED_CORRUPT");
        assert!(
            fs::symlink_metadata(root.path().join(PACKAGES_DIRECTORY))
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(memory.usage().used, 0);
    }

    #[test]
    fn package_store_open_memory_has_an_exact_nested_staging_boundary() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let provider = Arc::new(Provider::default());
        let initial_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
        let store = open_test_store_at(root.path(), provider.clone(), initial_memory.clone());
        drop(store);
        assert_eq!(initial_memory.usage().used, 0);

        let stage = root
            .path()
            .join(PACKAGES_DIRECTORY)
            .join(format!(".stage-{}", "1".repeat(32)));
        make_private_directory(&stage);
        make_private_file(&stage.join(LOCATOR_FILE), b"staged-locator");
        let config = EncryptedReplicationConfig {
            max_logical_manifest_bytes: 1024 * 1024,
            max_physical_manifest_bytes: 2 * 1024 * 1024,
            max_locator_bytes: 2 * 1024 * 1024,
            max_payload_bytes: 1024 * 1024,
            capacity_emergency_reserve_bytes: 0,
            ..EncryptedReplicationConfig::default()
        };
        let required = minimum_package_store_open_memory_bytes(config).unwrap();
        let short = SharedMemoryBudget::new(required - 1);
        assert_eq!(
            try_open_test_store_at(root.path(), provider.clone(), short.clone())
                .unwrap_err()
                .code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        assert!(stage.is_dir());
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(required);
        let store = try_open_test_store_at(root.path(), provider, exact.clone()).unwrap();
        assert!(!stage.exists());
        drop(store);
        assert_eq!(exact.usage().used, 0);
    }

    #[test]
    fn common_export_publishes_only_three_ciphertext_package_members() {
        let required = export_memory_upper_bound(
            &plan(),
            EncryptedReplicationConfig {
                max_logical_manifest_bytes: 1024 * 1024,
                max_physical_manifest_bytes: 2 * 1024 * 1024,
                max_locator_bytes: 2 * 1024 * 1024,
                max_payload_bytes: 1024 * 1024,
                capacity_emergency_reserve_bytes: 0,
                ..EncryptedReplicationConfig::default()
            },
        )
        .unwrap();
        let (_root, store, provider, physical_memory) = fixture(required * 2);
        let _root = crate::test_root::FailureRoot::new(_root);
        let session = store
            .export_session(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let common_memory = SharedMemoryBudget::new(8 * 1024 * 1024);
        let mut exporter = RawPackageExporter::begin_with_sink_factory(
            plan(),
            ReplicationExportEncoding::raw(),
            &session,
            &common_memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        let first = b"private-rule-document-marker".repeat(400);
        let second = b"private-route-payload-marker".repeat(500);
        exporter.push(11, &first).unwrap();
        exporter.push(12, &second).unwrap();
        let batch = exporter
            .finish(RawExportReceipt::new(11, 12, 2).unwrap())
            .unwrap();
        let publication = session.take_publication(&batch).unwrap();
        assert_eq!(provider.generates.load(Ordering::Relaxed), 2);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);
        assert!(publication.payload_physical_bytes() > batch.payload_bytes);
        assert!(publication.manifest_physical_bytes() > 0);
        assert_eq!(publication.reference().batch(), &batch);

        let directory = store.package_path(publication.reference());
        let members = fs::read_dir(&directory)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect::<BTreeSet<_>>();
        assert_eq!(
            members,
            BTreeSet::from([
                LOCATOR_FILE.into(),
                PHYSICAL_MANIFEST_FILE.into(),
                PAYLOAD_FILE.into(),
            ])
        );
        let locator = fs::read(directory.join(LOCATOR_FILE)).unwrap();
        assert_eq!(
            locator,
            publication
                .reference()
                .canonical_bytes(store.config)
                .unwrap()
        );
        for member in [PHYSICAL_MANIFEST_FILE, PAYLOAD_FILE] {
            let bytes = fs::read(directory.join(member)).unwrap();
            for marker in [&first[..64], &second[..64]] {
                assert!(!bytes.windows(marker.len()).any(|window| window == marker));
            }
            assert!(!bytes.windows(32).any(|window| window == [17; 32]));
        }

        let source = store
            .package_source(
                vec![publication.reference().clone()],
                vec![KEY_ID.into()],
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        assert_eq!(
            cognivium_replication_api::PackageSource::next_batch(&source, 10).unwrap(),
            Some(batch.clone())
        );
        let mut actual = Vec::new();
        cognivium_replication_local::visit_verified_package(
            &source,
            &batch,
            &common_memory,
            Deadline::after(Duration::from_secs(30)),
            |sequence, bytes| {
                actual.push((sequence, bytes.to_vec()));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(actual, vec![(11, first), (12, second)]);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 2);
        let mut too_short = [0xaa; 1];
        assert_eq!(
            cognivium_replication_api::PackageSource::read_page(
                &source,
                &batch.package_digest,
                0,
                &mut too_short,
            )
            .unwrap_err()
            .code,
            "REPLICATION_BUFFER_LIMIT"
        );
        assert_eq!(too_short, [0]);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 2);
        drop(source);
        assert_eq!(physical_memory.usage().used, root_owner_memory_bytes());
        assert_eq!(common_memory.usage().used, 0);
        drop(session);
        drop(store);
        assert_eq!(physical_memory.usage().used, 0);
    }

    #[test]
    fn raw_lz4_and_zstd_batches_match_the_plain_store_exactly() {
        let (_root, store, provider, physical_memory) = fixture(32 * 1024 * 1024);
        let _root = crate::test_root::FailureRoot::new(_root);
        let plain_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let plain_store = LocalPackageStore::open(
            plain_root.path(),
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            LocalReplicationConfig {
                max_manifest_bytes: 1024 * 1024,
                max_export_payload_bytes: 1024 * 1024,
                capacity_emergency_reserve_bytes: 0,
                ..LocalReplicationConfig::default()
            },
        )
        .unwrap();
        for encoding in [
            ReplicationExportEncoding::raw(),
            ReplicationExportEncoding::adaptive_lz4_fast(),
            ReplicationExportEncoding::adaptive_zstd_level1(),
        ] {
            let plain_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
            let mut plain = plain_store
                .begin_export(
                    plan(),
                    encoding,
                    &plain_memory,
                    Deadline::after(Duration::from_secs(30)),
                )
                .unwrap();
            plain.push(11, &[0x11; 8_192]).unwrap();
            plain.push(12, &[0x22; 8_192]).unwrap();
            let expected = plain
                .finish(RawExportReceipt::new(11, 12, 2).unwrap())
                .unwrap();

            let session = store
                .export_session(Deadline::after(Duration::from_secs(30)))
                .unwrap();
            let encrypted_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
            let mut encrypted = RawPackageExporter::begin_with_sink_factory(
                plan(),
                encoding,
                &session,
                &encrypted_memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
            encrypted.push(11, &[0x11; 8_192]).unwrap();
            encrypted.push(12, &[0x22; 8_192]).unwrap();
            let actual = encrypted
                .finish(RawExportReceipt::new(11, 12, 2).unwrap())
                .unwrap();
            let publication = session.take_publication(&actual).unwrap();
            assert_eq!(actual, expected);
            assert_eq!(publication.reference().batch(), &expected);
            assert_eq!(plain_memory.usage().used, 0);
            assert_eq!(encrypted_memory.usage().used, 0);
        }
        assert_eq!(provider.generates.load(Ordering::Relaxed), 6);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);
        assert_eq!(physical_memory.usage().used, root_owner_memory_bytes());
        drop(store);
        assert_eq!(physical_memory.usage().used, 0);
    }

    #[test]
    fn one_byte_short_physical_memory_rejects_before_stage_or_kms() {
        let config = EncryptedReplicationConfig {
            max_logical_manifest_bytes: 1024 * 1024,
            max_physical_manifest_bytes: 2 * 1024 * 1024,
            max_locator_bytes: 2 * 1024 * 1024,
            max_payload_bytes: 1024 * 1024,
            capacity_emergency_reserve_bytes: 0,
            ..EncryptedReplicationConfig::default()
        };
        let required = export_memory_upper_bound(&plan(), config).unwrap();
        let (_root, store, provider, physical_memory) =
            fixture(root_owner_memory_bytes() + required - 1);
        let _root = crate::test_root::FailureRoot::new(_root);
        assert_eq!(
            physical_memory.usage().limit - physical_memory.usage().used,
            required - 1
        );
        let session = store
            .export_session(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let error = RawPackageExporter::begin_with_sink_factory(
            plan(),
            ReplicationExportEncoding::raw(),
            &session,
            &SharedMemoryBudget::new(8 * 1024 * 1024),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap_err();
        assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
        assert_eq!(provider.generates.load(Ordering::Relaxed), 0);
        assert_eq!(physical_memory.usage().used, root_owner_memory_bytes());
        assert!(
            fs::read_dir(store.root().join(PACKAGES_DIRECTORY))
                .unwrap()
                .next()
                .is_none()
        );
        assert_eq!(
            session
                .take_publication(&batch_for_plan())
                .unwrap_err()
                .code,
            "REPLICATION_ENCRYPTED_SESSION"
        );
        drop(session);
        drop(store);
        assert_eq!(physical_memory.usage().used, 0);
        // The exact operation admission still fits after the fixed root fee;
        // the failed arm above is exactly one byte short of that same charge.
        let (_exact_root, exact_store, exact_provider, exact_memory) =
            fixture(root_owner_memory_bytes() + required);
        let _exact_root = crate::test_root::FailureRoot::new(_exact_root);
        let exact_session = exact_store
            .export_session(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let common_memory = SharedMemoryBudget::new(8 * 1024 * 1024);
        let exporter = RawPackageExporter::begin_with_sink_factory(
            plan(),
            ReplicationExportEncoding::raw(),
            &exact_session,
            &common_memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        assert_eq!(exact_provider.generates.load(Ordering::Relaxed), 1);
        drop(exporter);
        drop(exact_session);
        drop(exact_store);
        assert_eq!(exact_memory.usage().used, 0);
        assert_eq!(common_memory.usage().used, 0);
    }

    #[test]
    fn generate_key_failures_and_late_success_cleanup_staging_without_deadline_renewal() {
        for (mode, expected_code, retryable, request_millis) in [
            (
                GenerateMode::Unavailable,
                "REPLICATION_ENCRYPTION_RETRY",
                true,
                30_000,
            ),
            (
                GenerateMode::Denied,
                "REPLICATION_KEY_DENIED",
                false,
                30_000,
            ),
            (
                GenerateMode::WrongKeyId,
                "REPLICATION_ENCRYPTED_CORRUPT",
                false,
                30_000,
            ),
            (GenerateMode::Delayed, "IO_ADMISSION_TIMEOUT", true, 10),
        ] {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let root = crate::test_root::FailureRoot::new(root);
            fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let operation_memory = SharedMemoryBudget::new(1024 * 1024);
            let (governor, _) = governor
                .observe_operation(
                    &operation_memory,
                    DeviceIoOperationLimits {
                        maximum_admitted_data_bytes: 1024 * 1024 * 1024,
                        maximum_metadata_operations: 10_000,
                    },
                    Deadline::after(Duration::from_secs(30)),
                )
                .unwrap();
            let provider = Arc::new(FailingGenerateProvider {
                mode,
                calls: AtomicUsize::new(0),
            });
            let physical_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
            let store = EncryptedPackageStore::open(
                root.path(),
                governor,
                EncryptedReplicationConfig {
                    max_logical_manifest_bytes: 1024 * 1024,
                    max_physical_manifest_bytes: 2 * 1024 * 1024,
                    max_locator_bytes: 2 * 1024 * 1024,
                    max_payload_bytes: 1024 * 1024,
                    capacity_emergency_reserve_bytes: 0,
                    ..EncryptedReplicationConfig::default()
                },
                provider.clone(),
                [1; 16],
                [2; 16],
                KEY_ID.into(),
                physical_memory.clone(),
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
            let session = store
                .export_session(Deadline::after(Duration::from_millis(request_millis)))
                .unwrap();
            let common_memory = SharedMemoryBudget::new(8 * 1024 * 1024);
            let error = RawPackageExporter::begin_with_sink_factory(
                plan(),
                ReplicationExportEncoding::raw(),
                &session,
                &common_memory,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap_err();
            assert_eq!(error.code, expected_code);
            assert_eq!(error.retryable, retryable);
            assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
            assert!(
                fs::read_dir(store.root().join(PACKAGES_DIRECTORY))
                    .unwrap()
                    .next()
                    .is_none()
            );
            assert_eq!(physical_memory.usage().used, root_owner_memory_bytes());
            assert_eq!(common_memory.usage().used, 0);
            drop(session);
            drop(store);
            assert_eq!(physical_memory.usage().used, 0);
        }
    }

    #[test]
    fn one_byte_short_source_memory_rejects_before_package_io_or_kms() {
        let config = EncryptedReplicationConfig {
            max_logical_manifest_bytes: 1024 * 1024,
            max_physical_manifest_bytes: 2 * 1024 * 1024,
            max_locator_bytes: 2 * 1024 * 1024,
            max_payload_bytes: 1024 * 1024,
            capacity_emergency_reserve_bytes: 0,
            ..EncryptedReplicationConfig::default()
        };
        let required = export_memory_upper_bound(&plan(), config).unwrap();
        let (_root, store, provider, physical_memory) = fixture(required * 2);
        let _root = crate::test_root::FailureRoot::new(_root);
        let session = store
            .export_session(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let common_memory = SharedMemoryBudget::new(8 * 1024 * 1024);
        let mut exporter = RawPackageExporter::begin_with_sink_factory(
            plan(),
            ReplicationExportEncoding::raw(),
            &session,
            &common_memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        exporter.push(11, b"first-private-record").unwrap();
        exporter.push(12, b"second-private-record").unwrap();
        let batch = exporter
            .finish(RawExportReceipt::new(11, 12, 2).unwrap())
            .unwrap();
        let publication = session.take_publication(&batch).unwrap();
        let references = vec![publication.reference().clone()];
        let allowed_keys = vec![KEY_ID.to_owned()];
        let retained = crate::source::retained_memory_charge(&references, &allowed_keys).unwrap();
        let source_required =
            crate::source::source_memory_upper_bound(retained, store.config).unwrap();
        let short_memory = SharedMemoryBudget::new(source_required - 1);
        let mut short_store = store.clone();
        short_store.memory = short_memory.clone();
        assert_eq!(
            short_store
                .package_source(
                    references,
                    allowed_keys,
                    Deadline::after(Duration::from_secs(30)),
                )
                .unwrap_err()
                .code,
            "MEMORY_BUDGET_EXCEEDED"
        );
        assert_eq!(provider.generates.load(Ordering::Relaxed), 2);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);
        assert_eq!(short_memory.usage().used, 0);
        assert_eq!(physical_memory.usage().used, root_owner_memory_bytes());
        assert_eq!(common_memory.usage().used, 0);
        drop(short_store);
        drop(session);
        drop(store);
        assert_eq!(physical_memory.usage().used, 0);
    }

    #[test]
    fn manifest_physical_corruption_rejects_before_kms_and_zeros_page_output() {
        let config = EncryptedReplicationConfig {
            max_logical_manifest_bytes: 1024 * 1024,
            max_physical_manifest_bytes: 2 * 1024 * 1024,
            max_locator_bytes: 2 * 1024 * 1024,
            max_payload_bytes: 1024 * 1024,
            capacity_emergency_reserve_bytes: 0,
            ..EncryptedReplicationConfig::default()
        };
        let required = export_memory_upper_bound(&plan(), config).unwrap();
        let (_root, store, provider, physical_memory) = fixture(required * 2);
        let _root = crate::test_root::FailureRoot::new(_root);
        let session = store
            .export_session(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let common_memory = SharedMemoryBudget::new(8 * 1024 * 1024);
        let mut exporter = RawPackageExporter::begin_with_sink_factory(
            plan(),
            ReplicationExportEncoding::raw(),
            &session,
            &common_memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        exporter.push(11, b"first-private-record").unwrap();
        exporter.push(12, b"second-private-record").unwrap();
        let batch = exporter
            .finish(RawExportReceipt::new(11, 12, 2).unwrap())
            .unwrap();
        let publication = session.take_publication(&batch).unwrap();
        let manifest_path = store
            .package_path(publication.reference())
            .join(PHYSICAL_MANIFEST_FILE);
        let manifest_length = fs::metadata(&manifest_path).unwrap().len();
        let mut manifest = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(manifest_path)
            .unwrap();
        let corruption_offset = manifest_length / 2;
        manifest.seek(SeekFrom::Start(corruption_offset)).unwrap();
        let mut byte = [0];
        manifest.read_exact(&mut byte).unwrap();
        byte[0] ^= 0x80;
        manifest.seek(SeekFrom::Start(corruption_offset)).unwrap();
        manifest.write_all(&byte).unwrap();
        manifest.sync_all().unwrap();
        drop(manifest);

        let source = store
            .package_source(
                vec![publication.reference().clone()],
                vec![KEY_ID.into()],
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        let mut output = vec![0xaa; batch.pages[0].encoded_bytes as usize];
        assert_eq!(
            cognivium_replication_api::PackageSource::read_page(
                &source,
                &batch.package_digest,
                0,
                &mut output,
            )
            .unwrap_err()
            .code,
            "REPLICATION_ENCRYPTED_CORRUPT"
        );
        assert!(output.iter().all(|byte| *byte == 0));
        assert_eq!(provider.generates.load(Ordering::Relaxed), 2);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);
        drop(source);
        assert_eq!(physical_memory.usage().used, root_owner_memory_bytes());
        assert_eq!(common_memory.usage().used, 0);
        drop(session);
        drop(store);
        assert_eq!(physical_memory.usage().used, 0);
    }

    #[test]
    fn source_rejects_unknown_members_symlinks_and_locator_mismatch_before_kms() {
        let config = EncryptedReplicationConfig {
            max_logical_manifest_bytes: 1024 * 1024,
            max_physical_manifest_bytes: 2 * 1024 * 1024,
            max_locator_bytes: 2 * 1024 * 1024,
            max_payload_bytes: 1024 * 1024,
            capacity_emergency_reserve_bytes: 0,
            ..EncryptedReplicationConfig::default()
        };
        let required = export_memory_upper_bound(&plan(), config).unwrap();
        let (_root, store, provider, physical_memory) = fixture(required * 2);
        let _root = crate::test_root::FailureRoot::new(_root);
        let session = store
            .export_session(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let common_memory = SharedMemoryBudget::new(8 * 1024 * 1024);
        let mut exporter = RawPackageExporter::begin_with_sink_factory(
            plan(),
            ReplicationExportEncoding::raw(),
            &session,
            &common_memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        exporter.push(11, b"first-private-record").unwrap();
        exporter.push(12, b"second-private-record").unwrap();
        let batch = exporter
            .finish(RawExportReceipt::new(11, 12, 2).unwrap())
            .unwrap();
        let publication = session.take_publication(&batch).unwrap();
        let directory = store.package_path(publication.reference());
        let source = store
            .package_source(
                vec![publication.reference().clone()],
                vec![KEY_ID.into()],
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
        let assert_zeroed_failure = || {
            let mut output = vec![0xaa; batch.pages[0].encoded_bytes as usize];
            assert_eq!(
                cognivium_replication_api::PackageSource::read_page(
                    &source,
                    &batch.package_digest,
                    0,
                    &mut output,
                )
                .unwrap_err()
                .code,
                "REPLICATION_ENCRYPTED_CORRUPT"
            );
            assert!(output.iter().all(|byte| *byte == 0));
        };

        make_private_file(&directory.join("UNKNOWN"), b"unknown-member");
        assert_zeroed_failure();
        fs::remove_file(directory.join("UNKNOWN")).unwrap();

        let payload = directory.join(PAYLOAD_FILE);
        let saved_payload = store.root().join("saved-payload-for-symlink-test");
        fs::rename(&payload, &saved_payload).unwrap();
        symlink(&saved_payload, &payload).unwrap();
        assert_zeroed_failure();
        fs::remove_file(&payload).unwrap();
        fs::rename(&saved_payload, &payload).unwrap();

        let locator_path = directory.join(LOCATOR_FILE);
        let mut locator = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(locator_path)
            .unwrap();
        let mut byte = [0];
        locator.read_exact(&mut byte).unwrap();
        byte[0] ^= 0x80;
        locator.seek(SeekFrom::Start(0)).unwrap();
        locator.write_all(&byte).unwrap();
        locator.sync_all().unwrap();
        drop(locator);
        assert_zeroed_failure();

        assert_eq!(provider.generates.load(Ordering::Relaxed), 2);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);
        drop(source);
        assert_eq!(physical_memory.usage().used, root_owner_memory_bytes());
        assert_eq!(common_memory.usage().used, 0);
        drop(session);
        drop(store);
        assert_eq!(physical_memory.usage().used, 0);
    }

    #[test]
    fn root_lock_rejects_a_second_store_owner() {
        let (_root, store, provider, physical_memory) = fixture(16 * 1024 * 1024);
        let error = EncryptedPackageStore::open(
            store.root(),
            store.governor.clone(),
            store.config,
            provider,
            store.database_id,
            store.security_domain,
            KEY_ID.into(),
            physical_memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap_err();
        assert_eq!(error.code, "REPLICATION_ENCRYPTED_BUSY");
    }

    #[test]
    fn reopen_reclaims_only_valid_private_staging_and_preserves_final_orphans() {
        let (_root, store, provider, physical_memory) = fixture(16 * 1024 * 1024);
        let packages = store.root().join(PACKAGES_DIRECTORY);
        let staging = packages.join(".stage-0123456789abcdef0123456789abcdef");
        make_private_directory(&staging);
        make_private_file(&staging.join(PAYLOAD_FILE), b"crash-private-ciphertext");
        let orphan = packages.join("p-untrusted-final-orphan");
        fs::create_dir(&orphan).unwrap();
        fs::write(orphan.join("UNKNOWN"), b"must-not-adopt-or-delete").unwrap();
        let governor = store.governor.clone();
        let config = store.config;
        drop(store);

        let reopened = EncryptedPackageStore::open(
            _root.path(),
            governor,
            config,
            provider.clone(),
            [1; 16],
            [2; 16],
            KEY_ID.into(),
            physical_memory.clone(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        assert!(!staging.exists());
        assert!(orphan.join("UNKNOWN").exists());
        assert_eq!(provider.generates.load(Ordering::Relaxed), 0);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);
        drop(reopened);
        assert_eq!(physical_memory.usage().used, 0);
    }

    #[test]
    fn invalid_private_staging_blocks_reconcile_before_any_deletion() {
        let (_root, store, provider, physical_memory) = fixture(16 * 1024 * 1024);
        let packages = store.root().join(PACKAGES_DIRECTORY);
        let valid = packages.join(".stage-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        make_private_directory(&valid);
        make_private_file(&valid.join(PAYLOAD_FILE), b"valid-private-ciphertext");
        let invalid = packages.join(".stage-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
        fs::create_dir(&invalid).unwrap();
        fs::write(invalid.join("UNKNOWN"), b"do-not-delete").unwrap();
        let governor = store.governor.clone();
        let config = store.config;
        drop(store);

        let error = EncryptedPackageStore::open(
            _root.path(),
            governor,
            config,
            provider.clone(),
            [1; 16],
            [2; 16],
            KEY_ID.into(),
            physical_memory.clone(),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap_err();
        assert_eq!(error.code, "REPLICATION_ENCRYPTED_CORRUPT");
        assert!(valid.join(PAYLOAD_FILE).exists());
        assert!(invalid.join("UNKNOWN").exists());
        assert_eq!(provider.generates.load(Ordering::Relaxed), 0);
        assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);
        assert_eq!(physical_memory.usage().used, 0);
    }

    #[test]
    fn process_fault_child() {
        let Some(root) = std::env::var_os(PROCESS_CHILD_ROOT_ENV) else {
            return;
        };
        let store = open_test_store_at(
            Path::new(&root),
            Arc::new(Provider::default()),
            SharedMemoryBudget::new(16 * 1024 * 1024),
        );
        let session = store
            .export_session(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        let common_memory = SharedMemoryBudget::new(8 * 1024 * 1024);
        let mut exporter = RawPackageExporter::begin_with_sink_factory(
            plan(),
            ReplicationExportEncoding::raw(),
            &session,
            &common_memory,
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
        exporter.push(11, b"process-private-first").unwrap();
        exporter.push(12, b"process-private-second").unwrap();
        let batch = exporter
            .finish(RawExportReceipt::new(11, 12, 2).unwrap())
            .unwrap();
        session.take_publication(&batch).unwrap();
    }

    #[test]
    fn real_process_faults_leave_only_reclaimable_staging_or_untrusted_final_orphans() {
        const POINTS: &[&str] = &[
            "payload_write",
            "payload_sync",
            "payload_readback",
            "manifest_kms",
            "manifest_write",
            "manifest_sync",
            "manifest_readback",
            "locator_sync",
            "staging_directory_sync",
            "after_rename",
            "after_parent_sync",
        ];
        for point in POINTS {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let output = Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg("store::tests::process_fault_child")
                .arg("--nocapture")
                .arg("--test-threads=1")
                .env(PROCESS_CHILD_ROOT_ENV, root.path())
                .env(crate::fault::process_fault_env(), point)
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                Some(86),
                "fault point {point} did not terminate: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let packages = root.path().join(PACKAGES_DIRECTORY);
            let before = fs::read_dir(&packages)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect::<Vec<_>>();
            let post_rename = point.starts_with("after_");
            assert_eq!(
                before
                    .iter()
                    .filter(|name| name.starts_with(".stage-"))
                    .count(),
                usize::from(!post_rename),
                "fault point {point} has unexpected private staging"
            );
            assert_eq!(
                before.iter().filter(|name| name.starts_with("p-")).count(),
                usize::from(post_rename),
                "fault point {point} has unexpected final revisions"
            );

            let provider = Arc::new(Provider::default());
            let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
            let reopened = open_test_store_at(root.path(), provider.clone(), memory.clone());
            let after = fs::read_dir(&packages)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect::<Vec<_>>();
            assert!(after.iter().all(|name| !name.starts_with(".stage-")));
            assert_eq!(
                after.iter().filter(|name| name.starts_with("p-")).count(),
                usize::from(post_rename)
            );
            if post_rename {
                let final_name = after.iter().find(|name| name.starts_with("p-")).unwrap();
                let members = fs::read_dir(packages.join(final_name))
                    .unwrap()
                    .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                    .collect::<BTreeSet<_>>();
                assert_eq!(
                    members,
                    BTreeSet::from([
                        LOCATOR_FILE.into(),
                        PHYSICAL_MANIFEST_FILE.into(),
                        PAYLOAD_FILE.into(),
                    ])
                );
            }
            assert_eq!(provider.generates.load(Ordering::Relaxed), 0);
            assert_eq!(provider.decrypts.load(Ordering::Relaxed), 0);
            drop(reopened);
            assert_eq!(memory.usage().used, 0);
        }
    }

    fn batch_for_plan() -> ReplicationBatch {
        let mut batch = ReplicationBatch {
            format_version: cognivium_replication_api::REPLICATION_FORMAT_VERSION,
            lineage_id: plan().lineage_id,
            source_id: plan().source_id,
            term: 3,
            seed_digest: plan().seed_digest,
            first_commit_seq: 11,
            last_commit_seq: 12,
            record_count: 2,
            previous_package_digest: plan().previous_package_digest,
            payload_bytes: 2,
            payload_digest: Digest::blake3(b"ab"),
            pages: vec![ReplicationPage {
                ordinal: 0,
                first_commit_seq: 11,
                last_commit_seq: 12,
                encoded_offset: 0,
                encoded_bytes: 2,
                decoded_bytes: 2,
                codec: cognivium_replication_api::ReplicationCodec::Raw,
                decoded_crc32: 0,
            }],
            package_digest: Digest::blake3(b"pending"),
        };
        batch.package_digest = batch.canonical_digest();
        batch
    }
}
