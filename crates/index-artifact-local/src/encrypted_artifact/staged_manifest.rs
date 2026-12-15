//! Shared construction and durable staging of encrypted artifact manifests.

use super::*;

impl EncryptedLocalArtifactStore {
    pub(super) fn write_staged_manifest(
        &self,
        staging_path: &Path,
        seed: cognivium_index_api::ArtifactManifestSeed,
        inventory: EncryptedPublicationInventory,
        limits: EncryptedArtifactLimits,
        manifest_memory: ArtifactLoadReservation,
        context: IoContext,
    ) -> Result<EncryptedArtifactPublicationReceipt> {
        self.write_staged_manifest_inner(
            staging_path,
            seed,
            inventory,
            limits,
            manifest_memory,
            context,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn write_staged_manifest_until(
        &self,
        staging_path: &Path,
        seed: cognivium_index_api::ArtifactManifestSeed,
        inventory: EncryptedPublicationInventory,
        limits: EncryptedArtifactLimits,
        manifest_memory: ArtifactLoadReservation,
        context: IoContext,
        deadline: Deadline,
    ) -> Result<EncryptedArtifactPublicationReceipt> {
        self.write_staged_manifest_inner(
            staging_path,
            seed,
            inventory,
            limits,
            manifest_memory,
            context,
            Some(deadline),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn write_staged_manifest_inner(
        &self,
        staging_path: &Path,
        seed: cognivium_index_api::ArtifactManifestSeed,
        inventory: EncryptedPublicationInventory,
        limits: EncryptedArtifactLimits,
        manifest_memory: ArtifactLoadReservation,
        context: IoContext,
        deadline: Option<Deadline>,
    ) -> Result<EncryptedArtifactPublicationReceipt> {
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        let format_version = inventory.format_version;
        let body = EncryptedArtifactManifestBody {
            format_version,
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            logical: ArtifactManifestBody {
                seed,
                files: inventory.logical_files,
                total_bytes: inventory.total_logical_bytes,
            },
            physical: inventory.physical,
            total_physical_bytes: inventory.total_physical_bytes,
        };
        body.validate(
            &body.logical.seed.key,
            format_version,
            self.root.active_root(),
            limits,
        )?;
        let logical_manifest_digest = Digest::blake3(
            &serde_json::to_vec(&body.logical)
                .map_err(|_| corrupt("encrypted artifact manifest encoding failed"))?,
        );
        let manifest_digest = Digest::blake3(
            &serde_json::to_vec(&body)
                .map_err(|_| corrupt("encrypted artifact manifest encoding failed"))?,
        );
        let manifest = EncryptedArtifactManifest {
            body,
            manifest_digest,
        };
        let manifest_bytes = serde_json::to_vec_pretty(&manifest)
            .map_err(|_| corrupt("encrypted artifact manifest encoding failed"))?;
        if manifest_bytes.len() > limits.max_manifest_bytes {
            return Err(limit("encrypted artifact manifest exceeds byte limit"));
        }
        #[cfg(any(test, feature = "fault-injection"))]
        self.store
            .maybe_fail(crate::PublishFailurePoint::FileSync)?;
        artifact_io::write_new_synced_with_deadline(
            &staging_path.join(MANIFEST_FILE),
            &manifest_bytes,
            &self.store.device_io,
            context,
            deadline,
        )?;
        Ok(EncryptedArtifactPublicationReceipt {
            manifest,
            logical_manifest_digest,
            _memory: manifest_memory,
        })
    }
}
