//! Recovery-only cleanup for files outside the authenticated Storage head.

use std::mem::size_of;

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::IoContext;

use super::{
    EncryptedManifest, EncryptedManifestFiles, PublicationPhase, SLOT_NAMES, corrupt, limit,
};
use crate::metadata_io::{self, MetadataMemoryPool};

#[derive(Debug, Default, Eq, PartialEq)]
pub(crate) struct ReclaimReport {
    pub removed_files: usize,
    pub removed_bytes: u64,
}

impl EncryptedManifestFiles<'_> {
    /// The caller holds the exclusive root lock and has not started a new
    /// writer or handed out an old-generation reader since this reopen.
    pub(crate) fn reclaim_orphans(
        &mut self,
        authenticated: &EncryptedManifest,
    ) -> Result<ReclaimReport> {
        self.reclaim_with_hook(authenticated, &|_| Ok(()))
    }

    pub(super) fn reclaim_with_hook(
        &mut self,
        authenticated: &EncryptedManifest,
        hook: &dyn Fn(usize) -> Result<()>,
    ) -> Result<ReclaimReport> {
        if !self.reclaim_ready || !self.fence.is_healthy() {
            return Err(StableError::new(
                "RECOVERY_REQUIRED",
                "encrypted Storage reclaim requires a fresh authenticated reopen",
            ));
        }
        let context = IoContext::maintenance();
        let _context = context.enter()?;
        self.root.validate_disk(&self.database_dir, self.governor)?;
        let head = self.current_head_for(authenticated)?;

        let active_count = authenticated
            .logical
            .bases
            .len()
            .checked_add(authenticated.logical.runs.len())
            .ok_or_else(limit)?;
        let active_memory = active_count
            .checked_mul(size_of::<&str>())
            .ok_or_else(limit)?;
        let _active_memory = super::reserve_memory(self.memory, active_memory)?;
        let retired_memory = authenticated
            .retired
            .len()
            .checked_mul(size_of::<&str>())
            .ok_or_else(limit)?;
        let _retired_memory = super::reserve_memory(self.memory, retired_memory)?;
        let mut retired = Vec::new();
        retired
            .try_reserve_exact(authenticated.retired.len())
            .map_err(|_| super::allocation_failed())?;
        retired.extend(authenticated.retired.iter());
        retired.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        let mut active = Vec::new();
        active
            .try_reserve_exact(active_count)
            .map_err(|_| super::allocation_failed())?;
        active.extend(
            authenticated
                .logical
                .bases
                .iter()
                .map(|base| base.file.name.as_str()),
        );
        active.extend(
            authenticated
                .logical
                .runs
                .iter()
                .map(|run| run.file.name.as_str()),
        );
        active.sort_unstable();
        if active.windows(2).any(|names| names[0] == names[1]) {
            return Err(corrupt());
        }

        let entries = metadata_io::collect_directory_bounded(
            &self.directory,
            self.config.max_directory_entries,
            self.governor,
            context,
            &MetadataMemoryPool::new(self.memory.clone()),
        )?;
        let selected_slot = SLOT_NAMES[head.slot as usize];
        let mut seen_head = false;
        let mut seen_slot = false;
        let mut seen_active = 0usize;
        for entry in entries.iter() {
            let name = entry.name.to_str().ok_or_else(corrupt)?;
            if !entry.file_type.is_file() || !recognized_name(name, &active) {
                return Err(corrupt());
            }
            if super::retirement::is_quarantine_name(name) {
                let (generation, original) =
                    super::retirement::quarantine_parts(name).ok_or_else(corrupt)?;
                let index = retired
                    .binary_search_by(|record| record.name.as_str().cmp(original))
                    .map_err(|_| corrupt())?;
                let record = retired[index];
                if record.retired_generation != generation
                    || record.phase
                        == crate::encrypted_manifest::retired::RetirementPhase::Published
                {
                    return Err(corrupt());
                }
            }
            seen_head |= name == "MANIFEST.head";
            seen_slot |= name == selected_slot;
            if active.binary_search(&name).is_ok() {
                seen_active += 1;
            }
        }
        if !seen_head || !seen_slot || seen_active != active.len() {
            return Err(corrupt());
        }

        self.reclaim_ready = false;
        let attempt = self.fence.begin_io(PublicationPhase::RecoverySync)?;
        let mut report = ReclaimReport::default();
        let mut retired_files = 0usize;
        let mut retired_bytes = 0u64;
        for entry in entries.iter() {
            let name = entry.name.to_str().ok_or_else(corrupt)?;
            if is_control_name(name)
                || active.binary_search(&name).is_ok()
                || super::retirement::is_quarantine_name(name)
            {
                continue;
            }
            let retirement = retired
                .binary_search_by(|record| record.name.as_str().cmp(name))
                .ok()
                .map(|i| retired[i]);
            if let Some(record) = retirement
                && (self.config.quarantine_grace_seconds != 0
                    || record.phase
                        != crate::encrypted_manifest::retired::RetirementPhase::Published
                    || retired_files >= self.config.max_purge_files
                    || retired_bytes
                        .checked_add(record.physical.physical_bytes)
                        .is_none_or(|n| n > self.config.max_purge_bytes))
            {
                continue;
            }
            let path = self.directory.join(name);
            let metadata = metadata_io::symlink_metadata(&path, self.governor, context)?;
            if !metadata.file_type().is_file() {
                return Err(corrupt());
            }
            // Fresh authenticated recovery has no retired reader handoff.
            // Zero grace preserves the original immediate cleanup contract;
            // receipt confirmation remains for the online Control protocol.
            let _retired_input = retirement
                .map(|record| self.verify_retired_input(record))
                .transpose()?;
            let next_files = report.removed_files.checked_add(1).ok_or_else(limit)?;
            let next_bytes = report
                .removed_bytes
                .checked_add(metadata.len())
                .ok_or_else(limit)?;
            metadata_io::remove_file(&path, self.governor, context)?;
            report.removed_files = next_files;
            report.removed_bytes = next_bytes;
            if retirement.is_some() {
                self.physical_metrics.remove_retired_file(metadata.len());
                retired_files += 1;
                retired_bytes = retired_bytes
                    .checked_add(metadata.len())
                    .ok_or_else(limit)?;
            } else {
                self.physical_metrics.remove_known_file(metadata.len());
            }
            hook(report.removed_files)?;
        }
        if report.removed_files > 0 {
            metadata_io::sync_directory(&self.directory, self.governor, context)?;
        }
        attempt.complete();
        Ok(report)
    }
}

pub(super) fn recognized_name(name: &str, active: &[&str]) -> bool {
    is_control_name(name)
        || active.binary_search(&name).is_ok()
        || is_ciphertext_name(name)
        || is_temporary_name(name)
        || super::retirement::is_quarantine_name(name)
}

fn is_control_name(name: &str) -> bool {
    name == "MANIFEST.head" || SLOT_NAMES.contains(&name)
}

fn is_ciphertext_name(name: &str) -> bool {
    for (prefix, suffix) in [("BASE-", ".cvseg.enc"), ("RUN-", ".cvdelta.enc")] {
        if let Some(body) = name
            .strip_prefix(prefix)
            .and_then(|body| body.strip_suffix(suffix))
        {
            let Some((generation, ordinal)) = body.split_once('-') else {
                return false;
            };
            return generation.len() == 20
                && generation.parse::<u64>().is_ok_and(|value| value > 0)
                && ordinal.len() == 4
                && ordinal.bytes().all(|byte| byte.is_ascii_digit());
        }
    }
    false
}

fn is_temporary_name(name: &str) -> bool {
    let Some((target, nonce)) = name
        .strip_prefix('.')
        .and_then(|name| name.split_once(".tmp-"))
    else {
        return false;
    };
    if matches!(target, "MANIFEST-0" | "MANIFEST-1" | "MANIFEST.head") {
        return nonce.len() == 32
            && nonce
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase());
    }
    if !is_ciphertext_name(target) {
        return false;
    }
    nonce.split_once('-').is_some_and(|(pid, nanos)| {
        !pid.is_empty()
            && !nanos.is_empty()
            && pid.bytes().all(|byte| byte.is_ascii_digit())
            && nanos.bytes().all(|byte| byte.is_ascii_digit())
    })
}
