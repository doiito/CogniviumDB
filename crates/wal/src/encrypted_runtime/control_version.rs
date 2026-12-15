//! Bounded capture of the exact original Control publication; no namespace I/O.
use super::*;
use crate::encrypted_manifest_files::{ResidentControlVersion, VerifiedControlModel};
use cognivium_common::{MemoryReservation, positioned_io::PositionedRead};

/// Original immutable Control version. Keep the original live runtime, active
/// key policy and exclusive root lock for its lifetime; historical-key and
/// physical inventory leases are separate from these two retained descriptors.
pub struct EncryptedWalControlVersion {
    version: Arc<ResidentControlVersion>,
    resources: EncryptedWalResources,
    _owner: MemoryReservation,
}

/// Strictly authenticated original head/slot files and charged decoded metadata.
pub struct AuthenticatedEncryptedWalControlVersion {
    decoded: VerifiedControlModel,
    source: EncryptedWalControlVersion,
}

impl fmt::Debug for EncryptedWalControlVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptedWalControlVersion")
            .field("generation", &self.version.generation())
            .finish_non_exhaustive()
    }
}
impl fmt::Debug for AuthenticatedEncryptedWalControlVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthenticatedEncryptedWalControlVersion")
            .field("generation", &self.generation())
            .finish_non_exhaustive()
    }
}

impl EncryptedWalRuntime {
    /// Shares the original selected Control version without KMS, namespace or
    /// bulk metadata work. Later authentication does not borrow this runtime.
    pub fn capture_control_version(&self) -> Result<EncryptedWalControlVersion> {
        self.require_active()?;
        let version = self
            .current
            .as_ref()
            .expect("checked active")
            .control_version()?;
        if !version.matches_resources(&self.resources)
            || version.generation() != self.manifest.generation
        {
            return Err(corrupt("encrypted WAL Control capture owner differs"));
        }
        let governor = match self.resources.governor.capture_required_operation() {
            Ok(governor) => governor,
            Err(error) if error.code == "IO_OPERATION_REQUIRED" => {
                self.resources.governor.capture_write_operation()?
            }
            Err(error) => return Err(error),
        };
        let policy = &self.resources.root;
        let mut bytes = size_of::<AuthenticatedEncryptedWalControlVersion>()
            .checked_add(policy.key_id.capacity())
            .and_then(|n| {
                n.checked_add(
                    policy
                        .historical_key_ids
                        .capacity()
                        .checked_mul(size_of::<String>())?,
                )
            })
            .and_then(|n| {
                n.checked_add(
                    (policy.historical_key_ids.len() + 3).checked_mul(size_of::<[usize; 8]>())?,
                )
            })
            .and_then(|n| {
                n.checked_add(
                    policy
                        .historical_key_ids
                        .len()
                        .checked_mul(size_of::<&str>())?,
                )
            })
            .ok_or_else(|| limit("encrypted WAL Control capture memory overflow"))?;
        for key in &policy.historical_key_ids {
            bytes = bytes
                .checked_add(key.capacity())
                .ok_or_else(|| limit("encrypted WAL Control policy memory overflow"))?;
        }
        let owner = self.resources.memory.reserve_adapter_decode(bytes)?;
        let mut resources = super::retention_plan::try_clone_resources(&self.resources)?;
        resources.governor = governor;
        Ok(EncryptedWalControlVersion {
            version,
            resources,
            _owner: owner,
        })
    }
}

impl EncryptedWalControlVersion {
    pub(super) fn matches_prefix(&self, prefix: &crate::EncryptedWalCurrentPrefix) -> Result<bool> {
        Ok(prefix.matches_control(&self.version, &self.resources))
    }
    pub(super) fn resources(&self) -> &EncryptedWalResources {
        &self.resources
    }
    pub fn generation(&self) -> u64 {
        self.version.generation()
    }

    pub fn authenticate(self) -> Result<AuthenticatedEncryptedWalControlVersion> {
        self.resources
            .governor
            .operation_deadline(Deadline::unbounded())?;
        self.resources.config.validate()?;
        self.resources
            .memory
            .validate_limit(self.resources.config.recovery_memory_hard_bytes)?;
        let history = self.resources.root.historical_refs()?;
        let root = self.resources.root.borrowed(&history);
        root.validate()?;
        // The bounded borrowed-policy vector was admitted in capture's owner
        // charge and cannot escape this synchronous authentication.
        let decoded = self.version.authenticate(&self.resources, root)?;
        self.resources
            .governor
            .operation_deadline(Deadline::unbounded())?;
        drop(history);
        Ok(AuthenticatedEncryptedWalControlVersion {
            decoded,
            source: self,
        })
    }
}

impl AuthenticatedEncryptedWalControlVersion {
    pub(super) fn manifest(&self) -> &EncryptedManifest {
        &self.decoded.manifest
    }
    pub(super) fn resources(&self) -> &EncryptedWalResources {
        self.source.resources()
    }
    pub fn generation(&self) -> u64 {
        self.decoded.manifest.generation
    }
    pub fn published_head(&self) -> u64 {
        self.decoded.manifest.durable_head
    }
    pub fn slot_name(&self) -> &'static str {
        self.source.version.slot_name()
    }
    pub fn head_bytes(&self) -> u64 {
        self.source.version.head().bytes
    }
    pub fn head_digest(&self) -> [u8; 32] {
        self.source.version.head().digest
    }
    pub fn slot_bytes(&self) -> u64 {
        self.source.version.manifest().bytes
    }
    pub fn slot_digest(&self) -> [u8; 32] {
        self.source.version.manifest().digest
    }
    pub fn head_source(&self) -> &impl PositionedRead {
        self.source.version.head()
    }
    pub fn slot_source(&self) -> &impl PositionedRead {
        self.source.version.manifest()
    }
    /// Use this exact captured account for later governed copying. Physical
    /// positioned backends do not independently debit the account.
    pub fn source_io(&self) -> &DeviceIoGovernor {
        &self.source.resources.governor
    }
}
