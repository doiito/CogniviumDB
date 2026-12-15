//! A one-use parent authenticated outside the runtime publication guard.
//! This carries no reusable opener, plaintext manifest, or borrowed runtime.
use super::*;

fn charge(total: &mut usize, bytes: usize) -> Result<()> {
    *total = total
        .checked_add(bytes)
        .ok_or_else(|| limit("encrypted WAL parent memory overflow"))?;
    Ok(())
}
fn owned_json_bytes(value: &serde_json::Value, depth: usize) -> Result<usize> {
    if depth > 128 {
        return Err(limit("encrypted WAL parent descriptor exceeds depth"));
    }
    let mut bytes = 128;
    match value {
        serde_json::Value::String(value) => charge(&mut bytes, value.capacity())?,
        serde_json::Value::Array(values) => {
            charge(
                &mut bytes,
                values
                    .capacity()
                    .checked_mul(size_of::<serde_json::Value>())
                    .ok_or_else(|| limit("encrypted WAL parent descriptor memory overflow"))?,
            )?;
            for value in values {
                charge(&mut bytes, owned_json_bytes(value, depth + 1)?)?;
            }
        }
        serde_json::Value::Object(values) => {
            // Cover a sparsely filled BTree node and its child links for every
            // live entry. No JSON encoding or second retained graph is built.
            for (key, value) in values {
                charge(&mut bytes, 32 * size_of::<(String, serde_json::Value)>())?;
                charge(&mut bytes, key.capacity())?;
                charge(&mut bytes, owned_json_bytes(value, depth + 1)?)?;
            }
        }
        _ => {}
    }
    Ok(bytes)
}

#[derive(Clone, Copy)]
pub(super) struct HeadCiphertextBinding {
    pub bytes: usize,
    pub digest: [u8; 32],
}

pub(crate) struct AuthenticatedManifestParent {
    directory: PathBuf,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    head: ManifestHead,
    ciphertext: HeadCiphertextBinding,
    model_digest: [u8; 32],
    unresolved_count: usize,
    unresolved_digest: Option<[u8; 32]>,
    settlement: Option<SettlementCheckpoint>,
    anchor: Option<crate::WalRetentionAnchor>,
    anchor_generation: Option<u64>,
    memory: WalRecoveryMemory,
    _owner: cognivium_common::MemoryReservation,
}
impl std::fmt::Debug for AuthenticatedManifestParent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthenticatedManifestParent")
            .finish_non_exhaustive()
    }
}

impl<'a> EncryptedManifestFiles<'a> {
    /// Only a successful authenticated reopen can mint this parent. Move the
    /// bounded original head; do not clone the manifest or any business data.
    pub(crate) fn into_authenticated_parent(self) -> Result<AuthenticatedManifestParent> {
        if !self.fence.is_healthy() {
            return Err(corrupt(
                "encrypted WAL parent requires authenticated reopen",
            ));
        }
        let ciphertext = self
            .authenticated_head
            .ok_or_else(|| corrupt("encrypted WAL parent lacks original ciphertext binding"))?;
        let model_digest = self
            .published_model_digest
            .ok_or_else(|| corrupt("encrypted WAL parent lacks authenticated model"))?;
        let head = self
            .head
            .ok_or_else(|| corrupt("encrypted WAL parent lacks authenticated pointer"))?;
        let mut bytes = size_of::<AuthenticatedManifestParent>()
            .checked_add(self.directory.capacity())
            .and_then(|n| n.checked_add(head.key_id.capacity()))
            .and_then(|n| n.checked_add(128))
            .ok_or_else(|| limit("encrypted WAL parent memory overflow"))?;
        if let Some(anchor) = &self.published_anchor {
            for string in [
                &anchor.provider,
                &anchor.artifact_path,
                &anchor.artifact_digest.algorithm,
                &anchor.artifact_digest.value,
            ] {
                charge(&mut bytes, string.capacity())?;
            }
            charge(
                &mut bytes,
                owned_json_bytes(&anchor.provider_descriptor, 0)?,
            )?;
        }
        let owner = self.memory.reserve_adapter_decode(bytes)?;
        Ok(AuthenticatedManifestParent {
            directory: self.directory,
            database_id: self.database_id,
            security_domain: self.security_domain,
            head,
            ciphertext,
            model_digest,
            unresolved_count: self.published_unresolved_count,
            unresolved_digest: self.published_unresolved_digest,
            settlement: self.published_settlement,
            anchor: self.published_anchor,
            anchor_generation: self.published_anchor_generation,
            memory: self.memory.clone(),
            _owner: owner,
        })
    }

    /// Recheck exact authenticated bytes under the original root lock. This
    /// path cannot decrypt or call a provider; the live model must be identical
    /// to the model authenticated before the runtime guard was acquired.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn rebind_authenticated_parent(
        directory: &Path,
        config: &'a WalConfig,
        governor: &'a DeviceIoGovernor,
        memory: &'a WalRecoveryMemory,
        provider: &'a dyn KeyProvider,
        root: TrustedManifestRoot<'a>,
        deadline: Option<Deadline>,
        parent: AuthenticatedManifestParent,
        manifest: &EncryptedManifest,
    ) -> Result<Self> {
        if parent.directory != directory
            || parent.database_id != root.database_id
            || parent.security_domain != root.security_domain
            || !parent.memory.shares_account(memory)
            || manifest.generation != parent.head.generation
            || manifest.durable_head != parent.head.durable_head
        {
            return Err(corrupt("encrypted WAL authenticated parent owner differs"));
        }
        let mut owner = Self::new_with_deadline(
            directory, config, governor, memory, provider, root, deadline,
        )?;
        if !owner.policy().allows_key(&parent.head.key_id) {
            return Err(corrupt(
                "encrypted WAL authenticated parent key policy differs",
            ));
        }
        {
            let _encode_memory = memory.reserve_adapter_decode(config.max_manifest_bytes)?;
            let canonical =
                manifest.encode_plaintext(config, root.database_id, root.security_domain)?;
            if *blake3::hash(&canonical).as_bytes() != parent.model_digest {
                return Err(corrupt("encrypted WAL authenticated parent model differs"));
            }
        }
        owner.verify_authenticated_file(
            HEAD_NAME,
            parent.ciphertext.bytes as u64,
            parent.ciphertext.digest,
        )?;
        owner.verify_authenticated_file(
            SLOT_NAMES[parent.head.slot as usize],
            parent.head.file_bytes,
            parent.head.file_digest,
        )?;
        owner.head = Some(parent.head);
        owner.authenticated_head = Some(parent.ciphertext);
        owner.published_model_digest = Some(parent.model_digest);
        owner.published_unresolved_count = parent.unresolved_count;
        owner.published_unresolved_digest = parent.unresolved_digest;
        owner.published_settlement = parent.settlement;
        owner.published_anchor = parent.anchor;
        owner.published_anchor_generation = parent.anchor_generation;
        owner._authenticated_parent_owner = Some(parent._owner);
        Ok(owner)
    }

    fn verify_authenticated_file(&self, name: &str, bytes: u64, digest: [u8; 32]) -> Result<()> {
        crate::encrypted_io::verify_file_digest(
            &self.directory.join(name),
            bytes,
            digest,
            self.memory,
            self.io(IoContext::commit_recovery()),
            &self.namespace,
        )
    }
}
