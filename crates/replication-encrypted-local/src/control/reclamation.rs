use std::mem::size_of;
use std::path::PathBuf;

use cognivium_common::{Deadline, Digest, MemoryReservation, Result, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, directory_io::GovernedDirectory};

use super::{
    CATALOG_DIRECTORY, CONTROL_MEMORY_ENVELOPE_BYTES, ControlStorage,
    EncryptedRetentionStateHandle, EncryptedSourceControl, EncryptedSourceStateHandle,
    MAX_ALLOWED_KEY_IDS, ResidentCatalog, ResidentCatalogRecord, SOURCE_FILE,
    catalog_record_memory_bytes, catalog_slots_memory_bytes, corrupt, lock_error,
};
use crate::control_model::EncryptedRetentionHead;
use crate::framed_object::FRAMED_OBJECT_MEMORY_HARD_BYTES;
use crate::io;
use crate::store::{PACKAGES_DIRECTORY, PRIVATE_MEMBERS};

const GC_PREFIX: &str = ".gc-";
const RECLAMATION_VECTOR_ENVELOPE_BYTES: usize = 4096;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EncryptedReclamationReceipt {
    floor: u64,
    catalogs: u64,
    packages: u64,
    payload_bytes: u64,
    pending_gc: u64,
}

impl EncryptedReclamationReceipt {
    pub const fn floor(self) -> u64 {
        self.floor
    }

    pub const fn catalogs(self) -> u64 {
        self.catalogs
    }

    pub const fn packages(self) -> u64 {
        self.packages
    }

    pub const fn payload_bytes(self) -> u64 {
        self.payload_bytes
    }

    pub const fn pending_gc(self) -> u64 {
        self.pending_gc
    }
}

struct ReclamationCandidate {
    catalog: PathBuf,
    catalog_gc: PathBuf,
    package: PathBuf,
    package_gc: PathBuf,
    payload_bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum NamespaceObjectKind {
    Package,
    Catalog,
}

struct NamespaceObject {
    kind: NamespaceObjectKind,
    final_path: PathBuf,
    gc_path: PathBuf,
}

struct ReclamationNamespacePlan {
    objects: Vec<NamespaceObject>,
    _memory: MemoryReservation,
}

impl EncryptedSourceControl {
    pub fn reclaim_acknowledged_prefix(
        &self,
        requested: Deadline,
    ) -> Result<EncryptedReclamationReceipt> {
        self.reclaim_acknowledged_prefix_using(None, requested)
    }

    pub fn reclaim_acknowledged_prefix_with_io(
        &self,
        operation_io: &DeviceIoGovernor,
        requested: Deadline,
    ) -> Result<EncryptedReclamationReceipt> {
        self.reclaim_acknowledged_prefix_using(Some(operation_io), requested)
    }

    fn reclaim_acknowledged_prefix_using(
        &self,
        operation_io: Option<&DeviceIoGovernor>,
        requested: Deadline,
    ) -> Result<EncryptedReclamationReceipt> {
        let _operation = self.runtime.operation.lock().map_err(lock_error)?;
        let pin_floor = self.runtime.catalog_pin_floor()?;
        let mut runtime = self.runtime.lock().map_err(lock_error)?;
        runtime.ensure_healthy()?;
        let retention = runtime
            .retention
            .clone()
            .ok_or_else(retention_not_configured)?;
        let (governor, deadline) = match operation_io {
            Some(operation_io) => self
                .storage
                .write_operation_with_io(operation_io, requested)?,
            None => self.storage.write_operation(requested)?,
        };
        self.storage.reconcile_reclamation(
            &runtime.state,
            &runtime.catalog,
            Some(&retention),
            &governor,
            deadline,
        )?;
        let acknowledgement_floor = retention
            .reclamation_floor()?
            .ok_or_else(acknowledgement_incomplete)?;
        let _record_slots = self
            .storage
            .store
            .memory
            .reserve(reclamation_record_slots_memory(runtime.catalog.entries)?)?;
        let mut records = Vec::new();
        records
            .try_reserve_exact(runtime.catalog.entries)
            .map_err(|_| {
                super::allocation("encrypted replication reclamation slot allocation failed")
            })?;
        if records.capacity() > runtime.catalog.entries {
            return Err(super::allocation(
                "encrypted replication reclamation slots exceeded their admission",
            ));
        }
        let mut next = runtime.catalog.tail.as_deref();
        let mut remaining = runtime.catalog.entries;
        while remaining > 0 {
            let record = next.ok_or_else(|| {
                corrupt("encrypted replication resident catalog ended during reclamation")
            })?;
            records.push(record);
            next = record.previous.as_deref();
            remaining -= 1;
        }
        if next.is_some() || records.len() != runtime.catalog.entries {
            return Err(corrupt(
                "encrypted replication resident catalog exceeds its declared reclamation count",
            ));
        }
        records.reverse();
        let removable_limit = records
            .len()
            .saturating_sub(1)
            .min(self.storage.store.config.max_orphan_entries);
        let remove_count = records
            .iter()
            .take(removable_limit)
            .take_while(|record| {
                record.entry.reference().batch().last_commit_seq <= acknowledgement_floor
                    && pin_floor.is_none_or(|floor| {
                        record.entry.reference().batch().last_commit_seq < floor
                    })
            })
            .count();
        if remove_count == 0 {
            return Ok(EncryptedReclamationReceipt {
                floor: runtime.state.0.head.retained_through(),
                catalogs: 0,
                packages: 0,
                payload_bytes: 0,
                pending_gc: 0,
            });
        }
        let retained = &records[remove_count..];
        let first_retained = retained[0];
        let remaining_catalog_bytes = retained.iter().try_fold(0_u64, |bytes, record| {
            bytes
                .checked_add(record.descriptor.binding().physical_bytes)
                .ok_or_else(|| {
                    super::limit("encrypted replication retained catalog bytes overflow")
                })
        })?;
        let _candidate_memory = self
            .storage
            .store
            .memory
            .reserve(reclamation_candidate_memory(
                remove_count,
                self.storage.store.config.max_path_bytes,
            )?)?;
        let mut candidates = Vec::new();
        candidates.try_reserve_exact(remove_count).map_err(|_| {
            super::allocation("encrypted replication reclamation candidate allocation failed")
        })?;
        if candidates.capacity() > remove_count {
            return Err(super::allocation(
                "encrypted replication reclamation candidates exceeded their admission",
            ));
        }
        for record in &records[..remove_count] {
            candidates.push(reclamation_candidate(&self.storage, record)?);
        }
        let namespace_plan =
            self.storage
                .collect_namespace_plan(&runtime.catalog, &governor, deadline)?;
        let recovery_memory = catalog_recovery_memory(retained)?;
        let recovery_budget = self
            .storage
            .store
            .memory
            .reserve(recovery_memory)?
            .into_prepaid_budget();
        let source_reservation = self.storage.reserve_resident()?;
        let retention_reservation = self.storage.reserve_resident()?;
        let source_capacity = self.storage.reserve_capacity(&governor, deadline)?;
        let retention_capacity = self.storage.reserve_capacity(&governor, deadline)?;
        self.storage.require_reclamation_snapshot(
            &runtime.state,
            &retention,
            &governor,
            deadline,
        )?;
        let previous_source_file_digest =
            Digest::from_blake3_bytes(runtime.state.0.source.binding.physical_digest);
        let mut allowed_slots = [""; MAX_ALLOWED_KEY_IDS];
        let allowed = self.storage.fill_allowed(&mut allowed_slots)?;
        let new_source = runtime.state.0.head.reclaim_catalog_prefix(
            &first_retained.entry,
            &first_retained.descriptor,
            retained.len() as u64,
            remaining_catalog_bytes,
            acknowledgement_floor,
            retention.canonical_digest(),
            previous_source_file_digest,
            allowed,
            self.storage.store.config,
        )?;
        let retention_revision = retention
            .head()
            .control_revision()
            .checked_add(1)
            .ok_or_else(|| corrupt("encrypted replication retention revision overflows"))?;
        let new_retention = EncryptedRetentionHead::from_state(
            self.storage.store.database_id,
            self.storage.store.security_domain,
            &new_source,
            (*retention).clone(),
            retention_revision,
            self.storage.store.config,
        )?;

        let source_binding = match self.storage.publish_replace_with_capacity(
            &new_source,
            &governor,
            source_capacity,
            deadline,
        ) {
            Ok(binding) => binding,
            Err(failure) => {
                runtime.recovery_required |= failure.uncertain;
                return Err(failure.error);
            }
        };
        runtime.state = self.storage.resident(
            new_source.clone(),
            source_binding,
            self.storage.store.active_key_id.clone(),
            source_reservation,
        );
        let retention_binding = match self.storage.publish_retention_replace_with_capacity(
            &new_retention,
            &governor,
            retention_capacity,
            deadline,
        ) {
            Ok(binding) => binding,
            Err(failure) => {
                runtime.recovery_required = true;
                return Err(failure.error);
            }
        };
        runtime.retention = Some(self.storage.resident_retention(
            new_retention,
            retention_binding,
            self.storage.store.active_key_id.clone(),
            retention_reservation,
        ));
        let new_catalog = match self.storage.recover_catalog_with_memory(
            &new_source,
            &governor,
            &recovery_budget,
            deadline,
        ) {
            Ok(catalog) => catalog,
            Err(error) => {
                runtime.recovery_required = true;
                return Err(error);
            }
        };
        runtime.catalog = new_catalog;
        let mut receipt = EncryptedReclamationReceipt {
            floor: new_source.retained_through(),
            catalogs: remove_count as u64,
            packages: remove_count as u64,
            payload_bytes: candidates.iter().try_fold(0_u64, |bytes, candidate| {
                bytes.checked_add(candidate.payload_bytes).ok_or_else(|| {
                    super::limit("encrypted replication reclaimed payload bytes overflow")
                })
            })?,
            pending_gc: (remove_count as u64)
                .checked_mul(2)
                .ok_or_else(|| super::limit("encrypted replication pending GC count overflows"))?,
        };
        for candidate in &candidates {
            reclaim_candidate(&self.storage, candidate, &governor, deadline)?;
            receipt.pending_gc = receipt.pending_gc.saturating_sub(2);
        }
        namespace_plan.execute(&self.storage, &governor, deadline)?;
        Ok(receipt)
    }
}

impl ControlStorage {
    pub(super) fn reconcile_reclamation(
        &self,
        source: &EncryptedSourceStateHandle,
        catalog: &ResidentCatalog,
        retention: Option<&EncryptedRetentionStateHandle>,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<()> {
        let head = &source.0.head;
        if head.reclamation_prefix_tip()?.is_none() {
            return Ok(());
        }
        let retention = retention.ok_or_else(|| {
            corrupt("encrypted replication reclaimed source has no retention authority")
        })?;
        if retention.head().retained_through() != head.retained_through() {
            return Err(corrupt(
                "encrypted replication reclamation heads are not aligned",
            ));
        }
        let plan = self.collect_namespace_plan(catalog, governor, deadline)?;
        self.require_reclamation_snapshot(source, retention, governor, deadline)?;
        plan.execute(self, governor, deadline)
    }

    fn collect_namespace_plan(
        &self,
        catalog: &ResidentCatalog,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<ReclamationNamespacePlan> {
        let memory_bytes = namespace_plan_memory_bytes(
            catalog.entries,
            self.store.config.max_orphan_entries,
            self.store.config.max_path_bytes,
        )?;
        let memory = self.store.memory.reserve(memory_bytes)?;
        let mut catalog_names = Vec::new();
        let mut package_names = Vec::new();
        catalog_names
            .try_reserve_exact(catalog.entries)
            .map_err(|_| {
                super::allocation("encrypted replication catalog namespace allocation failed")
            })?;
        package_names
            .try_reserve_exact(catalog.entries)
            .map_err(|_| {
                super::allocation("encrypted replication package namespace allocation failed")
            })?;
        if catalog_names.capacity() > catalog.entries || package_names.capacity() > catalog.entries
        {
            return Err(super::allocation(
                "encrypted replication namespace authority exceeded its admission",
            ));
        }
        let mut next = catalog.tail.as_deref();
        for _ in 0..catalog.entries {
            let record = next.ok_or_else(|| {
                corrupt("encrypted replication catalog ended during namespace collection")
            })?;
            let identity = record.descriptor.identity()?;
            let path = self.catalog_path(identity.generation, record.entry.entry_digest())?;
            catalog_names.push(path_name(&path)?.to_owned());
            package_names.push(record.entry.reference().directory_name());
            next = record.previous.as_deref();
        }
        if next.is_some() {
            return Err(corrupt(
                "encrypted replication catalog exceeds its namespace authority",
            ));
        }
        catalog_names.sort_unstable();
        package_names.sort_unstable();
        if catalog_names.windows(2).any(|pair| pair[0] == pair[1])
            || package_names.windows(2).any(|pair| pair[0] == pair[1])
        {
            return Err(corrupt(
                "encrypted replication namespace authority contains duplicates",
            ));
        }

        let mut objects = Vec::new();
        objects
            .try_reserve_exact(self.store.config.max_orphan_entries)
            .map_err(|_| {
                super::allocation("encrypted replication orphan plan allocation failed")
            })?;
        if objects.capacity() > self.store.config.max_orphan_entries {
            return Err(super::allocation(
                "encrypted replication orphan plan exceeded its admission",
            ));
        }
        scan_namespace(
            self,
            &self.store.root().join(CATALOG_DIRECTORY),
            NamespaceObjectKind::Catalog,
            &catalog_names,
            &mut objects,
            governor,
            deadline,
        )?;
        scan_namespace(
            self,
            &self.store.root().join(PACKAGES_DIRECTORY),
            NamespaceObjectKind::Package,
            &package_names,
            &mut objects,
            governor,
            deadline,
        )?;
        objects.sort_unstable_by(|left, right| {
            left.kind
                .cmp(&right.kind)
                .then_with(|| left.final_path.cmp(&right.final_path))
        });
        if objects
            .windows(2)
            .any(|pair| pair[0].kind == pair[1].kind && pair[0].final_path == pair[1].final_path)
        {
            return Err(corrupt(
                "encrypted replication orphan has duplicate final and GC forms",
            ));
        }
        Ok(ReclamationNamespacePlan {
            objects,
            _memory: memory,
        })
    }

    fn require_reclamation_snapshot(
        &self,
        source: &EncryptedSourceStateHandle,
        retention: &EncryptedRetentionStateHandle,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<()> {
        let source_binding = source.0.source.binding;
        io::verify_regular_blake3(
            &self.store.root().join(SOURCE_FILE),
            source_binding.physical_bytes,
            source_binding.physical_digest,
            governor,
            self.store.context,
            deadline,
        )?;
        let retention_binding = retention.binding();
        io::verify_regular_blake3(
            &self.store.root().join(super::RETENTION_FILE),
            retention_binding.physical_bytes,
            retention_binding.physical_digest,
            governor,
            self.store.context,
            deadline,
        )
    }
}

impl ReclamationNamespacePlan {
    fn execute(
        &self,
        storage: &ControlStorage,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<()> {
        for object in self
            .objects
            .iter()
            .filter(|object| object.kind == NamespaceObjectKind::Package)
        {
            reclaim_package_object(
                storage,
                &object.final_path,
                &object.gc_path,
                governor,
                deadline,
            )?;
        }
        for object in self
            .objects
            .iter()
            .filter(|object| object.kind == NamespaceObjectKind::Catalog)
        {
            reclaim_catalog_object(
                storage,
                &object.final_path,
                &object.gc_path,
                governor,
                deadline,
            )?;
        }
        Ok(())
    }
}

fn scan_namespace(
    storage: &ControlStorage,
    directory: &std::path::Path,
    kind: NamespaceObjectKind,
    reachable: &[String],
    objects: &mut Vec<NamespaceObject>,
    governor: &DeviceIoGovernor,
    deadline: Deadline,
) -> Result<()> {
    let maximum = reachable
        .len()
        .checked_add(storage.store.config.max_orphan_entries)
        .ok_or_else(|| super::limit("encrypted replication namespace entry limit overflows"))?;
    let mut observed = 0_usize;
    let mut reachable_observed = 0_usize;
    let mut reader = GovernedDirectory::open_with_deadline(
        directory,
        governor,
        storage.store.context,
        &storage.store.memory,
        deadline,
    )?;
    while let Some(batch) = reader.next_batch()? {
        for entry in batch.entries() {
            observed = observed
                .checked_add(1)
                .ok_or_else(|| super::limit("encrypted replication namespace count overflows"))?;
            if observed > maximum {
                return Err(super::limit(
                    "encrypted replication namespace exceeds its entry limit",
                ));
            }
            let name = entry
                .name()
                .to_str()
                .ok_or_else(|| corrupt("encrypted replication namespace member is not UTF-8"))?;
            let (gc, base) = parse_namespace_name(kind, name)
                .ok_or_else(|| corrupt("encrypted replication namespace member name is invalid"))?;
            let selected = reachable
                .binary_search_by(|candidate| candidate.as_str().cmp(base))
                .is_ok();
            let path = directory.join(name);
            match kind {
                NamespaceObjectKind::Catalog => {
                    if !entry.file_type().is_file()
                        || !io::private_regular_exists(
                            &path,
                            governor,
                            storage.store.context,
                            deadline,
                        )?
                    {
                        return Err(corrupt(
                            "encrypted replication catalog namespace member is not private",
                        ));
                    }
                }
                NamespaceObjectKind::Package => {
                    if !entry.file_type().is_dir()
                        || !io::private_directory_exists(
                            &path,
                            governor,
                            storage.store.context,
                            deadline,
                        )?
                    {
                        return Err(corrupt(
                            "encrypted replication package namespace member is not private",
                        ));
                    }
                    if gc {
                        io::validate_private_directory_members(
                            &path,
                            PRIVATE_MEMBERS,
                            governor,
                            storage.store.context,
                            &storage.store.memory,
                            deadline,
                        )?;
                    } else {
                        io::require_exact_members(
                            &path,
                            PRIVATE_MEMBERS,
                            governor,
                            storage.store.context,
                            deadline,
                        )?;
                    }
                }
            }
            if selected {
                if gc {
                    return Err(corrupt(
                        "encrypted replication selected authority exists only as GC",
                    ));
                }
                reachable_observed = reachable_observed.checked_add(1).ok_or_else(|| {
                    super::limit("encrypted replication reachable namespace count overflows")
                })?;
                continue;
            }
            if objects.len() == storage.store.config.max_orphan_entries {
                return Err(super::limit(
                    "encrypted replication orphan namespace exceeds its entry limit",
                ));
            }
            let final_path = directory.join(base);
            let gc_path = gc_path(&final_path, storage.store.config.max_path_bytes)?;
            objects.push(NamespaceObject {
                kind,
                final_path,
                gc_path,
            });
        }
    }
    if reachable_observed != reachable.len() {
        return Err(corrupt(
            "encrypted replication selected namespace member is absent",
        ));
    }
    Ok(())
}

fn parse_namespace_name(kind: NamespaceObjectKind, name: &str) -> Option<(bool, &str)> {
    let (gc, base) = match name.strip_prefix(GC_PREFIX) {
        Some(base) => (true, base),
        None => (false, name),
    };
    let valid = match kind {
        NamespaceObjectKind::Catalog => valid_catalog_name(base),
        NamespaceObjectKind::Package => valid_package_name(base),
    };
    valid.then_some((gc, base))
}

fn valid_catalog_name(name: &str) -> bool {
    let Some(body) = name
        .strip_prefix("c-")
        .and_then(|name| name.strip_suffix(".enc"))
    else {
        return false;
    };
    let Some((generation, digest)) = body.split_once('-') else {
        return false;
    };
    generation
        .parse::<u64>()
        .ok()
        .filter(|value| *value != 0 && value.to_string() == generation)
        .is_some()
        && valid_hex_digest(digest)
}

fn valid_package_name(name: &str) -> bool {
    let Some(body) = name.strip_prefix("p-") else {
        return false;
    };
    let Some((package, reference)) = body.split_once("-r-") else {
        return false;
    };
    valid_hex_digest(package) && valid_hex_digest(reference)
}

fn valid_hex_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn path_name(path: &std::path::Path) -> Result<&str> {
    path.file_name()
        .and_then(std::ffi::OsStr::to_str)
        .ok_or_else(|| corrupt("encrypted replication namespace path has no valid name"))
}

pub(super) fn namespace_plan_memory_bytes(
    reachable: usize,
    orphans: usize,
    maximum_path_bytes: usize,
) -> Result<usize> {
    let authority = maximum_path_bytes
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(2 * size_of::<String>()))
        .and_then(|bytes| bytes.checked_mul(reachable))
        .ok_or_else(|| {
            super::limit("encrypted replication authority namespace memory overflows")
        })?;
    let orphan = maximum_path_bytes
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(size_of::<NamespaceObject>()))
        .and_then(|bytes| bytes.checked_mul(orphans))
        .ok_or_else(|| super::limit("encrypted replication orphan namespace memory overflows"))?;
    authority
        .checked_add(orphan)
        .and_then(|bytes| bytes.checked_add(RECLAMATION_VECTOR_ENVELOPE_BYTES))
        .ok_or_else(|| super::limit("encrypted replication namespace memory overflows"))
}

fn reclamation_candidate(
    storage: &ControlStorage,
    record: &ResidentCatalogRecord,
) -> Result<ReclamationCandidate> {
    let identity = record.descriptor.identity()?;
    let catalog = storage.catalog_path(identity.generation, record.entry.entry_digest())?;
    let catalog_gc = gc_path(&catalog, storage.store.config.max_path_bytes)?;
    let package = storage.store.package_path(record.entry.reference());
    let package_gc = gc_path(&package, storage.store.config.max_path_bytes)?;
    Ok(ReclamationCandidate {
        catalog,
        catalog_gc,
        package,
        package_gc,
        payload_bytes: record.entry.reference().batch().payload_bytes,
    })
}

fn gc_path(path: &std::path::Path, maximum_path_bytes: usize) -> Result<PathBuf> {
    let name = path
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .ok_or_else(|| corrupt("encrypted replication reclamation path has no valid name"))?;
    let gc = path.with_file_name(format!("{GC_PREFIX}{name}"));
    if gc.as_os_str().as_encoded_bytes().len() > maximum_path_bytes {
        return Err(super::limit(
            "encrypted replication reclamation path exceeds its limit",
        ));
    }
    Ok(gc)
}

fn reclaim_candidate(
    storage: &ControlStorage,
    candidate: &ReclamationCandidate,
    governor: &DeviceIoGovernor,
    deadline: Deadline,
) -> Result<()> {
    reclaim_package_object(
        storage,
        &candidate.package,
        &candidate.package_gc,
        governor,
        deadline,
    )?;
    reclaim_catalog_object(
        storage,
        &candidate.catalog,
        &candidate.catalog_gc,
        governor,
        deadline,
    )
}

fn reclaim_package_object(
    storage: &ControlStorage,
    final_path: &std::path::Path,
    gc_path: &std::path::Path,
    governor: &DeviceIoGovernor,
    deadline: Deadline,
) -> Result<()> {
    let packages = storage.store.root().join(PACKAGES_DIRECTORY);
    let package_final =
        io::private_directory_exists(final_path, governor, storage.store.context, deadline)?;
    let package_gc =
        io::private_directory_exists(gc_path, governor, storage.store.context, deadline)?;
    match (package_final, package_gc) {
        (true, true) => {
            return Err(corrupt(
                "encrypted replication package has duplicate GC authorities",
            ));
        }
        (true, false) => {
            if !io::rename_no_replace(
                final_path,
                gc_path,
                governor,
                storage.store.context,
                deadline,
            )? {
                return Err(corrupt(
                    "encrypted replication package GC target appeared concurrently",
                ));
            }
            crate::fault::process_fault("reclaim_package_rename")?;
            io::sync_directory(&packages, governor, storage.store.context, deadline)?;
            crate::fault::process_fault("reclaim_package_directory_sync")?;
        }
        (false, true) | (false, false) => {}
    }
    if io::private_directory_exists(gc_path, governor, storage.store.context, deadline)? {
        io::remove_private_directory_members(
            gc_path,
            PRIVATE_MEMBERS,
            governor,
            storage.store.context,
            &storage.store.memory,
            deadline,
        )?;
        crate::fault::process_fault("reclaim_package_remove")?;
        io::sync_directory(&packages, governor, storage.store.context, deadline)?;
        crate::fault::process_fault("reclaim_package_remove_directory_sync")?;
    }
    Ok(())
}

fn reclaim_catalog_object(
    storage: &ControlStorage,
    final_path: &std::path::Path,
    gc_path: &std::path::Path,
    governor: &DeviceIoGovernor,
    deadline: Deadline,
) -> Result<()> {
    let catalog = storage.store.root().join(CATALOG_DIRECTORY);
    let catalog_final =
        io::private_regular_exists(final_path, governor, storage.store.context, deadline)?;
    let catalog_gc =
        io::private_regular_exists(gc_path, governor, storage.store.context, deadline)?;
    match (catalog_final, catalog_gc) {
        (true, true) => {
            return Err(corrupt(
                "encrypted replication catalog has duplicate GC authorities",
            ));
        }
        (true, false) => {
            if !io::rename_no_replace(
                final_path,
                gc_path,
                governor,
                storage.store.context,
                deadline,
            )? {
                return Err(corrupt(
                    "encrypted replication catalog GC target appeared concurrently",
                ));
            }
            crate::fault::process_fault("reclaim_catalog_rename")?;
            io::sync_directory(&catalog, governor, storage.store.context, deadline)?;
            crate::fault::process_fault("reclaim_catalog_directory_sync")?;
        }
        (false, true) | (false, false) => {}
    }
    if io::private_regular_exists(gc_path, governor, storage.store.context, deadline)? {
        if !io::remove_private_regular(gc_path, governor, storage.store.context, deadline)? {
            return Err(corrupt("encrypted replication catalog GC file disappeared"));
        }
        crate::fault::process_fault("reclaim_catalog_remove")?;
        io::sync_directory(&catalog, governor, storage.store.context, deadline)?;
        crate::fault::process_fault("reclaim_catalog_remove_directory_sync")?;
    }
    Ok(())
}

pub(super) fn catalog_recovery_memory(records: &[&ResidentCatalogRecord]) -> Result<usize> {
    let slots = catalog_slots_memory_bytes(records.len())?;
    let mut resident = 0_usize;
    let mut largest_scratch = 0_usize;
    for record in records {
        let logical = usize::try_from(record.descriptor.binding().logical_bytes)
            .map_err(|_| super::limit("encrypted replication catalog exceeds address space"))?;
        resident = resident
            .checked_add(catalog_record_memory_bytes(logical)?)
            .ok_or_else(|| super::limit("encrypted replication recovery memory overflows"))?;
        largest_scratch = largest_scratch.max(
            logical
                .checked_add(CONTROL_MEMORY_ENVELOPE_BYTES)
                .and_then(|bytes| bytes.checked_add(FRAMED_OBJECT_MEMORY_HARD_BYTES))
                .ok_or_else(|| super::limit("encrypted replication recovery scratch overflows"))?,
        );
    }
    slots
        .checked_add(resident)
        .and_then(|bytes| bytes.checked_add(largest_scratch))
        .ok_or_else(|| super::limit("encrypted replication recovery memory overflows"))
}

pub(super) fn reclamation_record_slots_memory(entries: usize) -> Result<usize> {
    entries
        .checked_mul(size_of::<&ResidentCatalogRecord>())
        .and_then(|bytes| bytes.checked_add(RECLAMATION_VECTOR_ENVELOPE_BYTES))
        .ok_or_else(|| super::limit("encrypted replication reclamation slots overflow"))
}

pub(super) fn reclamation_candidate_memory(
    entries: usize,
    maximum_path_bytes: usize,
) -> Result<usize> {
    let path_bytes = maximum_path_bytes
        .checked_mul(4)
        .and_then(|bytes| bytes.checked_add(size_of::<ReclamationCandidate>()))
        .ok_or_else(|| super::limit("encrypted replication reclamation path memory overflows"))?;
    entries
        .checked_mul(path_bytes)
        .and_then(|bytes| bytes.checked_add(RECLAMATION_VECTOR_ENVELOPE_BYTES))
        .ok_or_else(|| super::limit("encrypted replication reclamation candidates overflow"))
}

fn retention_not_configured() -> StableError {
    StableError::new(
        "REPLICATION_RETENTION_NOT_CONFIGURED",
        "encrypted replication has no required replica set",
    )
}

fn acknowledgement_incomplete() -> StableError {
    StableError::new(
        "REPLICATION_ACK_INCOMPLETE",
        "not every required encrypted replication receiver has acknowledged a head",
    )
}
