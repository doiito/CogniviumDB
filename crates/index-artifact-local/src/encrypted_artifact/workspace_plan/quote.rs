use super::*;
use std::io;

struct Count(usize);
impl io::Write for Count {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .ok_or_else(|| io::Error::other("JSON size overflows"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
pub(super) fn json_bytes(value: &impl Serialize) -> Result<usize> {
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value)
        .map_err(|_| limit("workspace quote JSON size overflows"))?;
    Ok(count.0)
}

/// The actual manifest schema, with maximum-width numbers and JSON strings.
/// A single entry is counted twice (logical/physical maps); only map commas
/// differ when extending the one-entry specimen to the declared file count.
pub(super) fn manifest_bytes(
    seed: &cognivium_index_api::ArtifactManifestSeed,
    count: u32,
) -> Result<usize> {
    let digest = || Digest {
        algorithm: "blake3".into(),
        value: "f".repeat(64),
    };
    let mut manifest = EncryptedArtifactManifest {
        body: EncryptedArtifactManifestBody {
            format_version: u16::MAX,
            database_id: [255; 16],
            security_domain: [255; 16],
            logical: ArtifactManifestBody {
                seed: seed.clone(),
                files: BTreeMap::new(),
                total_bytes: u64::MAX,
            },
            physical: BTreeMap::new(),
            total_physical_bytes: u64::MAX,
        },
        manifest_digest: digest(),
    };
    let empty = json_bytes(&manifest)?;
    let name = "\0".repeat(crate::MAX_ARTIFACT_FILENAME_BYTES);
    manifest.body.logical.files.insert(
        name.clone(),
        ArtifactFile {
            bytes: u64::MAX,
            digest: digest(),
        },
    );
    manifest.body.physical.insert(
        name,
        EncryptedArtifactFileBinding {
            object_id: [255; 16],
            generation: u64::MAX,
            key_id: "\0".repeat(MAX_KEY_ID_BYTES),
            logical_bytes: u64::MAX,
            logical_digest: [255; 32],
            physical_bytes: u64::MAX,
            physical_digest: [255; 32],
            header_digest: [255; 32],
            terminal_digest: [255; 32],
            data_frames: u32::MAX,
        },
    );
    let one = json_bytes(&manifest)?;
    let count = count as usize;
    empty
        .checked_add(
            (one - empty)
                .checked_mul(count)
                .ok_or_else(|| limit("manifest bound overflows"))?,
        )
        .and_then(|n| n.checked_add(count.saturating_sub(1).checked_mul(2)?))
        .map(|n| n.min(MAX_MANIFEST_BYTES))
        .ok_or_else(|| limit("manifest bound overflows"))
}

pub(super) fn costs(
    store: &EncryptedLocalArtifactStore,
    seed: &cognivium_index_api::ArtifactManifestSeed,
    admission: workspace_publish::EncryptedWorkspaceAdmission,
    limits: EncryptedWorkspaceResourceLimits,
    sync: Option<(&SharedMemoryBudget, usize)>,
    control_bytes: usize,
) -> Result<EncryptedWorkspaceResourceQuote> {
    let manifest = manifest_bytes(seed, admission.plan.final_file_count)?;
    let writer = cognivium_envelope_immutable::maximum_writer_memory_bytes(
        store
            .store
            .max_file_bytes
            .min(admission.plan.maximum_workspace_bytes),
        limits.maximum_rewrite_lag_bytes,
    )
    .map_err(|_| limit("workspace writer memory quote overflows"))?;
    let crypto = limits
        .maximum_live_readers
        .checked_mul(cognivium_envelope_immutable::ENCRYPTED_IO_MEMORY_HARD_BYTES)
        .and_then(|n| n.checked_add(writer))
        .ok_or_else(|| limit("workspace crypto memory quote overflows"))?;
    let path_bytes = crate::generation_lock::GenerationProtection::path_bytes_bound(&store.store)?;
    let guard = crate::generation_lock::GenerationProtection::charge_path_bytes(path_bytes)?;
    let cleanup =
        crate::quarantine_preparation::PreparedQuarantine::memory_bytes(&store.store, &seed.key)?;
    let tokens = (admission.live_file_count as usize)
        .checked_add(limits.maximum_live_readers)
        .and_then(|n| n.checked_mul(resources::allocation_memory_bytes()))
        .ok_or_else(|| limit("workspace allocation control quote overflows"))?;
    let readers = limits
        .maximum_live_readers
        .checked_mul(resources::reader_memory_bytes())
        .ok_or_else(|| limit("workspace reader control quote overflows"))?;
    let load = encrypted_manifest_memory_charge(manifest)?
        .checked_mul(2)
        .and_then(|n| {
            n.checked_add(
                crate::memory::range_snapshot_charge(
                    manifest,
                    admission.plan.final_file_count as usize,
                )
                .ok()?,
            )
        })
        .and_then(|n| n.checked_add(guard))
        .and_then(|n| n.checked_add(cleanup))
        .and_then(|n| {
            n.checked_add(cognivium_resource_governor::directory_cleanup::FLAT_CLEANUP_MEMORY_BYTES)
        })
        .and_then(|n| n.checked_add(control_bytes))
        .and_then(|n| n.checked_add(readers))
        .and_then(|n| n.checked_add(tokens))
        .ok_or_else(|| limit("workspace load memory quote overflows"))?;
    let recovery_load = interrupted::maximum_load_bytes(store, seed, manifest)?
        .checked_add(control_bytes)
        .ok_or_else(|| limit("encrypted recovery total quote overflows"))?;
    let load = load.max(recovery_load);
    let sync = sync
        .map(|(_, n)| store.workspace_sync_memory_bytes(admission.plan, n))
        .transpose()?
        .unwrap_or(0);
    let payload = admission
        .workspace_physical_upper
        .checked_add(limits.maximum_pinned_scratch_bytes)
        .ok_or_else(|| limit("workspace pinned physical quote overflows"))?;
    let workspace = payload
        .checked_add(manifest as u64)
        .ok_or_else(|| limit("workspace physical quote overflows"))?;
    let final_bytes = admission
        .final_physical_upper
        .checked_add(manifest as u64)
        .ok_or_else(|| limit("final physical quote overflows"))?;
    load.checked_add(crypto)
        .and_then(|n| n.checked_add(sync))
        .ok_or_else(|| limit("workspace total memory quote overflows"))?;
    Ok(EncryptedWorkspaceResourceQuote {
        workspace_bytes: workspace,
        final_bytes,
        load_memory: load,
        crypto_memory: crypto,
        sync_memory: sync,
        manifest_bytes: manifest,
        payload_bytes: payload,
        control_bytes,
    })
}
