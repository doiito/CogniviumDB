use std::fs;

use cognivium_common::{Digest, Result};
use cognivium_replication_api::{ReplicationSourceState, SourceId};
use cognivium_resource_governor::stream_io::metadata_result_operation;

use crate::{
    LocalPackageStore, corrupt, error,
    faults::{ReclamationFaultPoint, ReclamationHooks},
    io,
    store::package_name,
};

const GC_PREFIX: &str = ".gc-";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackageReclamationReceipt {
    pub floor: u64,
    pub packages: u64,
    pub payload_bytes: u64,
}

impl LocalPackageStore {
    /// Resolve a receiver head to the source-owned canonical chain digest.
    pub fn authoritative_digest(
        &self,
        source: &ReplicationSourceState,
        installed_head: u64,
    ) -> Result<Digest> {
        source.validate()?;
        if installed_head == source.seed.base_commit_seq {
            return Ok(source.seed.canonical_digest());
        }
        if installed_head == source.exported_head {
            // Also verify the anchor below; resident state alone cannot prove
            // that the package remains readable.
            let batch = self.verify(&source.last_package_digest)?;
            validate_source_package(source, &batch.source_id, batch.term, &batch.seed_digest)?;
            if batch.last_commit_seq != installed_head {
                return Err(corrupt("replication source anchor head disagrees"));
            }
            return Ok(batch.package_digest);
        }
        let mut found = None;
        for batch in self.inventory()? {
            if batch.last_commit_seq == installed_head {
                if found.is_some() {
                    return Err(corrupt(
                        "replication inventory contains duplicate package heads",
                    ));
                }
                let verified = self.verify(&batch.package_digest)?;
                validate_source_package(
                    source,
                    &verified.source_id,
                    verified.term,
                    &verified.seed_digest,
                )?;
                found = Some(verified.package_digest);
            }
        }
        found.ok_or_else(|| {
            error(
                "REPLICATION_ACK_PROOF_MISSING",
                "replication acknowledgement head has no retained source package",
            )
        })
    }

    pub fn reclaim_through(
        &self,
        source: &ReplicationSourceState,
        floor: u64,
    ) -> Result<PackageReclamationReceipt> {
        self.reclaim_through_with_hooks(source, floor, &ReclamationHooks::default())
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn reclaim_through_with_faults(
        &self,
        source: &ReplicationSourceState,
        floor: u64,
        controller: crate::ReclamationFaultController,
    ) -> Result<PackageReclamationReceipt> {
        self.reclaim_through_with_hooks(source, floor, &ReclamationHooks { controller })
    }

    fn reclaim_through_with_hooks(
        &self,
        source: &ReplicationSourceState,
        floor: u64,
        hooks: &ReclamationHooks,
    ) -> Result<PackageReclamationReceipt> {
        source.validate()?;
        if floor > source.exported_head {
            return Err(error(
                "REPLICATION_RECLAIM_FUTURE",
                "replication reclamation floor exceeds exported head",
            ));
        }
        self.reconcile_private_gc()?;
        let mut candidates = Vec::new();
        for batch in self.inventory()? {
            if batch.last_commit_seq <= floor && batch.package_digest != source.last_package_digest
            {
                let verified = self.verify(&batch.package_digest)?;
                validate_source_package(
                    source,
                    &verified.source_id,
                    verified.term,
                    &verified.seed_digest,
                )?;
                candidates.push(verified);
            }
        }
        let mut receipt = PackageReclamationReceipt {
            floor,
            packages: 0,
            payload_bytes: 0,
        };
        for batch in candidates {
            let source_path = self.packages.join(package_name(&batch.package_digest));
            let private = self.packages.join(format!(
                "{GC_PREFIX}{}-{}",
                batch.package_digest.value,
                uuid::Uuid::now_v7()
            ));
            io::rename_replace(&source_path, &private, &self.governor, self.context)?;
            hooks.hit(ReclamationFaultPoint::Renamed)?;
            io::sync_directory(&self.packages, &self.governor, self.context)?;
            hooks.hit(ReclamationFaultPoint::RenameDirectorySynced)?;
            io::remove_directory_all(&private, &self.governor, self.context)?;
            hooks.hit(ReclamationFaultPoint::Removed)?;
            io::sync_directory(&self.packages, &self.governor, self.context)?;
            hooks.hit(ReclamationFaultPoint::RemoveDirectorySynced)?;
            receipt.packages = receipt.packages.checked_add(1).ok_or_else(|| {
                error(
                    "REPLICATION_RECLAIM_LIMIT",
                    "replication reclaimed package count overflows",
                )
            })?;
            receipt.payload_bytes = receipt
                .payload_bytes
                .checked_add(batch.payload_bytes)
                .ok_or_else(|| {
                    error(
                        "REPLICATION_RECLAIM_LIMIT",
                        "replication reclaimed payload bytes overflow",
                    )
                })?;
        }
        Ok(receipt)
    }

    pub(crate) fn reconcile_private_gc(&self) -> Result<()> {
        let entries = metadata_result_operation(&self.governor, self.context, || {
            let mut private = Vec::new();
            for entry in fs::read_dir(&self.packages).map_err(crate::io_error)? {
                let entry = entry.map_err(crate::io_error)?;
                let name = entry.file_name();
                let Some(name) = name.to_str() else {
                    return Err(corrupt("replication package entry name is not UTF-8"));
                };
                if name.starts_with(GC_PREFIX) {
                    let file_type = entry.file_type().map_err(crate::io_error)?;
                    if !file_type.is_dir() || file_type.is_symlink() {
                        return Err(corrupt("replication private GC entry is invalid"));
                    }
                    private.push(entry.path());
                    if private.len() > self.config.max_inventory_entries {
                        return Err(error(
                            "REPLICATION_INVENTORY_LIMIT",
                            "replication private GC inventory exceeds its configured bound",
                        ));
                    }
                }
            }
            Ok(private)
        })?;
        if entries.is_empty() {
            return Ok(());
        }
        for path in entries {
            io::remove_directory_all(&path, &self.governor, self.context)?;
        }
        io::sync_directory(&self.packages, &self.governor, self.context)
    }
}

fn validate_source_package(
    source: &ReplicationSourceState,
    package_source: &SourceId,
    term: u64,
    seed_digest: &Digest,
) -> Result<()> {
    if package_source != &source.source_id
        || term != source.term
        || seed_digest != &source.seed.canonical_digest()
    {
        return Err(error(
            "REPLICATION_RECLAIM_IDENTITY",
            "replication package is outside the current source epoch",
        ));
    }
    Ok(())
}
