//! Original Control descriptors, bound to their original resources and ledger.
use super::*;
use cognivium_common::{MemoryReservation, positioned_io::PositionedRead};

pub(super) struct PendingControlVersion(Arc<ResidentControlVersion>);

pub(crate) struct ResidentControlVersion {
    origin: Arc<PhysicalMetrics>,
    memory: SharedMemoryBudget,
    governor: DeviceIoGovernor,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    key_policy: [u8; 32],
    pub(super) data: Option<ControlVersionData>,
    _owner: MemoryReservation,
}

pub(super) struct ControlVersionData {
    binding: [u8; 32],
    pub(super) head: ControlFile,
    pub(super) manifest: ControlFile,
    _historical_key: Option<Arc<crate::historical_keys::HistoricalKeyLease>>,
}

pub(super) struct ControlFile {
    file: File,
    pub(super) bytes: u64,
    pub(super) digest: [u8; 32],
}

impl ControlFile {
    pub(super) fn new(file: File, bytes: u64, digest: [u8; 32]) -> Self {
        Self {
            file,
            bytes,
            digest,
        }
    }
}

impl PositionedRead for ControlFile {
    fn physical_len(&self) -> io::Result<u64> {
        PositionedRead::physical_len(&self.file)
    }

    fn read_at(&self, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
        // Control is complete and immutable: expose real extra bytes past EOF.
        PositionedRead::read_at(&self.file, buffer, offset)
    }
}

impl std::fmt::Debug for ControlFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageControlInput")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for ResidentControlVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResidentStorageControlVersion")
            .finish_non_exhaustive()
    }
}

pub(super) const fn charge_bytes() -> usize {
    size_of::<ResidentControlVersion>() + 2 * size_of::<usize>() + size_of::<[usize; 8]>()
}

impl PendingControlVersion {
    pub(super) fn new(owner: &EncryptedManifestFiles<'_>) -> Result<Self> {
        let memory = reserve_memory(owner.memory, charge_bytes())?;
        Ok(Self(Arc::new(ResidentControlVersion {
            origin: owner.physical_metrics.clone(),
            memory: owner.memory.clone(),
            governor: owner.governor.clone(),
            database_id: owner.root.database_id,
            security_domain: owner.root.security_domain,
            key_policy: key_policy(owner.root),
            data: None,
            _owner: memory,
        })))
    }

    pub(super) fn matches(&self, owner: &EncryptedManifestFiles<'_>) -> bool {
        self.0.matches(owner)
    }

    pub(super) fn complete(
        mut self,
        head: &head::ManifestHead,
        head_input: ControlFile,
        manifest: ControlFile,
        historical_key: Option<Arc<crate::historical_keys::HistoricalKeyLease>>,
    ) -> Arc<ResidentControlVersion> {
        // Private linear pending Arc is never cloned. All memory was prepaid.
        Arc::get_mut(&mut self.0)
            .expect("unshared pending Storage Control")
            .data = Some(ControlVersionData {
            binding: head_binding(head),
            head: head_input,
            manifest,
            _historical_key: historical_key,
        });
        self.0
    }
}

impl ResidentControlVersion {
    pub(in crate::encrypted_manifest::files) fn successor(&self) -> Result<PendingControlVersion> {
        let memory = reserve_memory(&self.memory, charge_bytes())?;
        Ok(PendingControlVersion(Arc::new(Self {
            origin: self.origin.clone(),
            memory: self.memory.clone(),
            governor: self.governor.clone(),
            database_id: self.database_id,
            security_domain: self.security_domain,
            key_policy: self.key_policy,
            data: None,
            _owner: memory,
        })))
    }
    pub(super) fn matches(&self, owner: &EncryptedManifestFiles<'_>) -> bool {
        Arc::ptr_eq(&self.origin, &owner.physical_metrics)
            && self.memory.shares_account(owner.memory)
            && self.governor.shares_domain(owner.governor)
            && self.database_id == owner.root.database_id
            && self.security_domain == owner.root.security_domain
            && self.key_policy == key_policy(owner.root)
    }

    pub(super) fn authenticate(
        &self,
        owner: &EncryptedManifestFiles<'_>,
    ) -> Result<(
        control_reader::AuthenticatedHead,
        control_reader::VerifiedControlModel,
    )> {
        if !self.matches(owner) {
            return Err(corrupt());
        }
        self.authenticate_with(&owner.control_reader())
    }

    pub(crate) fn matches_head(&self, head: &head::ManifestHead) -> bool {
        self.data
            .as_ref()
            .is_some_and(|d| d.binding == head_binding(head))
    }

    pub(crate) fn inputs(
        &self,
    ) -> (
        &dyn PositionedRead,
        u64,
        [u8; 32],
        &dyn PositionedRead,
        u64,
        [u8; 32],
    ) {
        let d = self.data.as_ref().expect("completed Control version");
        (
            &d.head,
            d.head.bytes,
            d.head.digest,
            &d.manifest,
            d.manifest.bytes,
            d.manifest.digest,
        )
    }

    pub(crate) fn authenticate_with(
        &self,
        reader: &control_reader::ControlReader<'_>,
    ) -> Result<(
        control_reader::AuthenticatedHead,
        control_reader::VerifiedControlModel,
    )> {
        if !self.memory.shares_account(reader.memory)
            || !self.governor.shares_domain(reader.governor)
            || self.database_id != reader.root.database_id
            || self.security_domain != reader.root.security_domain
            || self.key_policy != key_policy(reader.root)
        {
            return Err(corrupt());
        }
        let data = self.data.as_ref().ok_or_else(corrupt)?;
        let head = reader.read_head(&data.head, data.head.bytes, Some(data.head.digest))?;
        if head_binding(&head.head) != data.binding
            || head.head.file_bytes != data.manifest.bytes
            || head.head.file_digest != data.manifest.digest
        {
            return Err(corrupt());
        }
        let model = reader.read_manifest(&data.manifest, data.manifest.bytes, &head.head)?;
        Ok((head, model))
    }
}

pub(super) fn head_binding(head: &head::ManifestHead) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(&[head.slot]);
    h.update(&head.generation.to_le_bytes());
    h.update(&head.object_id);
    h.update(&(head.key_id.len() as u64).to_le_bytes());
    h.update(head.key_id.as_bytes());
    h.update(&head.file_bytes.to_le_bytes());
    h.update(&head.header_digest);
    h.update(&head.file_digest);
    h.update(&head.payload_digest);
    h.update(&head.durable_head.to_le_bytes());
    h.update(&head.data_frames.to_le_bytes());
    *h.finalize().as_bytes()
}

fn key_policy(root: root::TrustedEncryptedRoot<'_>) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(b"cognivium.storage.control.key-policy.v1\0");
    h.update(&(root.active_key_id.len() as u64).to_le_bytes());
    h.update(root.active_key_id.as_bytes());
    h.update(&(root.historical_key_ids.len() as u64).to_le_bytes());
    for key in root.historical_key_ids {
        h.update(&(key.len() as u64).to_le_bytes());
        h.update(key.as_bytes());
    }
    *h.finalize().as_bytes()
}
