//! Single-use keys for the slot and head of one physical generation.
use super::*;
use cognivium_envelope_crypto::Sealer;

pub(in crate::encrypted_manifest::files) struct ControlKeys {
    slot: Sealer,
    head: Sealer,
}

impl ControlKeys {
    // Each header retains its key ID, wrapped key and encoded representation.
    pub(in crate::encrypted_manifest::files) const RETAINED_BYTES: usize =
        size_of::<Self>() + 4 * MAX_HEADER_BYTES + size_of::<[usize; 8]>();

    pub(in crate::encrypted_manifest::files) fn object_id(&self) -> [u8; 16] {
        self.slot.header().identity().object_id
    }

    pub(in crate::encrypted_manifest::files) fn generate(
        owner: &EncryptedManifestFiles<'_>,
        identity: ObjectIdentity,
    ) -> Result<Self> {
        owner
            .governor
            .write_operation_deadline(Deadline::unbounded())?;
        let slot = new_sealer_for(owner.provider, owner.root.active_key_id, identity)
            .map_err(root::key_error)?;
        owner
            .governor
            .write_operation_deadline(Deadline::unbounded())?;
        let head = new_sealer_for(
            owner.provider,
            owner.root.active_key_id,
            head::head_identity(owner.root.database_id, owner.root.security_domain)?,
        )
        .map_err(root::key_error)?;
        owner
            .governor
            .write_operation_deadline(Deadline::unbounded())?;
        Ok(Self { slot, head })
    }

    pub(super) fn into_sealers(
        self,
        owner: &EncryptedManifestFiles<'_>,
        identity: ObjectIdentity,
    ) -> Result<(Sealer, Sealer)> {
        if self.slot.header().identity() != identity
            || self.head.header().identity()
                != head::head_identity(owner.root.database_id, owner.root.security_domain)?
            || self.slot.header().key_id() != owner.root.active_key_id
            || self.head.header().key_id() != owner.root.active_key_id
        {
            return Err(corrupt());
        }
        Ok((self.slot, self.head))
    }
}

impl EncryptedManifestFiles<'_> {
    pub(in crate::encrypted_manifest::files) fn control_identity(
        &self,
        model: &EncryptedManifest,
        generation: u64,
        prepaid_id: Option<[u8; 16]>,
    ) -> Result<ObjectIdentity> {
        let object_id = match prepaid_id {
            Some(id) => id,
            None => {
                let mut id = [0; 16];
                getrandom::fill(&mut id).map_err(|_| {
                    StableError::new("STORAGE_ENCRYPTION_ERROR", "object ID unavailable")
                })?;
                id
            }
        };
        if object_id == [0; 16]
            || self
                .head
                .as_ref()
                .is_some_and(|head| head.object_id == object_id)
            || model
                .physical
                .iter()
                .any(|file| file.object_id == object_id)
        {
            return Err(corrupt());
        }
        Ok(ObjectIdentity {
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            object_id,
            generation,
            kind: ObjectKind::Control,
        })
    }
}
