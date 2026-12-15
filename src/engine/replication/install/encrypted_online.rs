use std::sync::{Arc, RwLock};

use cognivium_common::Digest;
use cognivium_replication_local::{InstalledGeneration, LocalGenerationReader};
use cognivium_resource_governor::{ResourceGovernor, ResourceGovernorSnapshot};

use super::super::*;
use super::encrypted_generation::{
    EncryptedGenerationContext, encrypted_generation_context,
    validate_encrypted_generation_manifest,
};
use super::generation::ManagedGenerationRuntime;
use super::online::{ManagedReplicaRefreshReceipt, validate_transition};
use crate::engine::encrypted_database::EncryptedManagedReplicaQueryOwner;

/// A non-cloneable query lease pinned to one immutable encrypted generation.
///
/// The lease intentionally does not dereference to `EncryptedDatabase` and
/// exposes no commit, maintenance, replication-source or key-rotation API.
///
/// ```compile_fail
/// use cogniviumdb::EncryptedManagedReplicaQueryLease;
/// fn cannot_clone(lease: &EncryptedManagedReplicaQueryLease) {
///     let _: EncryptedManagedReplicaQueryLease = lease.clone();
/// }
/// ```
///
/// ```compile_fail
/// use cogniviumdb::EncryptedManagedReplicaQueryLease;
/// fn cannot_write(lease: &EncryptedManagedReplicaQueryLease) {
///     lease.publish_hook_rule();
/// }
/// ```
#[derive(Debug)]
pub struct EncryptedManagedReplicaQueryLease {
    owner: Arc<EncryptedManagedReplicaQueryOwner>,
    generation_digest: Digest,
    installed_head: u64,
    hook_snapshot_digest: Digest,
    validation_context_digest: Digest,
}

impl EncryptedManagedReplicaQueryLease {
    pub fn generation_digest(&self) -> &Digest {
        &self.generation_digest
    }

    pub const fn installed_head(&self) -> u64 {
        self.installed_head
    }

    pub fn hook_snapshot_digest(&self) -> &Digest {
        &self.hook_snapshot_digest
    }

    pub fn validation_context_digest(&self) -> &Digest {
        &self.validation_context_digest
    }

    pub fn commit_seq(&self) -> Result<u64> {
        self.owner.commit_seq()
    }

    pub fn active_index_count(&self) -> Result<usize> {
        self.owner.active_index_count()
    }

    pub fn memories(&self, tenant: &str, agent_id: Option<&str>) -> Result<EncryptedMemoryList> {
        self.owner.memories(tenant, agent_id)
    }

    /// Observes the current Rule-catalog stamp and the authenticated
    /// Audit/Outbox tuple for one durable Hook Rule publication.
    pub fn hook_rule_observation(
        &self,
        sequence: u64,
        deadline_ms: u64,
    ) -> Result<EncryptedHookRuleCommitReceipt> {
        self.owner.hook_rule_observation(sequence, deadline_ms)
    }

    /// Observes the effective Resource, reversible raw-input witness, Rule
    /// stamp and authenticated Audit/Outbox tuple for one durable write.
    pub fn resource_observation(
        &self,
        sequence: u64,
        deadline_ms: u64,
    ) -> Result<EncryptedResourceCommitReceipt> {
        self.owner.resource_observation(sequence, deadline_ms)
    }
}

#[derive(Debug)]
struct EncryptedActiveGeneration {
    installed: InstalledGeneration,
    owner: Arc<EncryptedManagedReplicaQueryOwner>,
}

/// Atomically serves immutable encrypted managed generations without ever
/// constructing the writable `EncryptedDatabase` public owner.
#[derive(Debug)]
pub struct EncryptedManagedReplicaService {
    config: DatabaseConfig,
    runtime: DatabaseRuntime,
    resources: ResourceGovernor,
    reader: Arc<LocalGenerationReader>,
    context: EncryptedGenerationContext,
    active: RwLock<EncryptedActiveGeneration>,
}

impl EncryptedManagedReplicaService {
    pub fn open(config: DatabaseConfig) -> Result<Self> {
        Self::open_with_runtime(config, DatabaseRuntime::default())
    }

    pub fn open_with_runtime(config: DatabaseConfig, runtime: DatabaseRuntime) -> Result<Self> {
        if config.access_mode != DatabaseAccessMode::ReadOnlyReplica {
            return Err(Error::InvalidInput(
                "encrypted managed replica service requires ReadOnlyReplica access mode".into(),
            ));
        }
        let context = encrypted_generation_context(&config)?;
        let root_io = runtime.acquire_existing_directory(&config.data_dir, &config.resources.io)?;
        let resources = ResourceGovernor::with_device_io(config.resources.clone(), root_io.clone())
            .map_err(resource_error)?;
        let generation_runtime = ManagedGenerationRuntime::new(
            &config.replication_generation,
            &resources,
            runtime.integrity_tree_registry(),
        )?;
        let reader = Arc::new(generation_runtime.open_reader(
            &config.data_dir,
            root_io,
            config.replication,
        )?);
        let installed = reader
            .current()
            .map_err(replication_error)?
            .ok_or_else(|| {
                Error::IncompatibleFormat(
                    "encrypted managed replica has no current generation".into(),
                )
            })?;
        let owner = Arc::new(open_generation_owner(
            &config, &runtime, &resources, &reader, &installed, &context,
        )?);
        require_current_name(&reader, &installed)?;
        Ok(Self {
            config,
            runtime,
            resources,
            reader,
            context,
            active: RwLock::new(EncryptedActiveGeneration { installed, owner }),
        })
    }

    pub fn acquire(&self) -> Result<EncryptedManagedReplicaQueryLease> {
        let active = self
            .active
            .read()
            .map_err(|_| encrypted_lock_poisoned("read"))?;
        Ok(EncryptedManagedReplicaQueryLease {
            owner: active.owner.clone(),
            generation_digest: active.installed.manifest.generation_digest.clone(),
            installed_head: active.installed.manifest.receiver.installed_head,
            hook_snapshot_digest: self.context.hook_snapshot_digest.clone(),
            validation_context_digest: self.context.validation_context_digest.clone(),
        })
    }

    pub fn resource_snapshot(&self) -> Result<ResourceGovernorSnapshot> {
        self.resources.snapshot().map_err(resource_error)
    }

    pub fn refresh(&self) -> Result<ManagedReplicaRefreshReceipt> {
        let (previous, active_name) = {
            let active = self
                .active
                .read()
                .map_err(|_| encrypted_lock_poisoned("read"))?;
            let name = active
                .installed
                .manifest
                .generation_name()
                .map_err(replication_error)?;
            (active.installed.clone(), name)
        };
        let observed_name = self
            .reader
            .current_name()
            .map_err(replication_error)?
            .ok_or_else(|| encrypted_current_missing("serving"))?;
        if observed_name == active_name {
            let active = self
                .active
                .read()
                .map_err(|_| encrypted_lock_poisoned("read"))?;
            if active.installed.manifest.generation_digest == previous.manifest.generation_digest {
                return Ok(encrypted_receipt(&active, false));
            }
            return Err(encrypted_refresh_race());
        }

        let chain = self
            .reader
            .chain_after(&previous.manifest.generation_digest)
            .map_err(replication_error)?;
        if chain.is_empty() {
            return Err(encrypted_refresh_race());
        }
        let mut parent = &previous;
        for generation in &chain {
            validate_transition(parent, generation)?;
            validate_encrypted_generation_manifest(generation, &self.context)?;
            parent = generation;
        }
        let candidate = chain
            .last()
            .ok_or_else(|| corrupt_message("encrypted replica transition chain is empty"))?;
        let owner = Arc::new(open_generation_owner(
            &self.config,
            &self.runtime,
            &self.resources,
            &self.reader,
            candidate,
            &self.context,
        )?);
        require_current_name(&self.reader, candidate)?;

        let mut active = self
            .active
            .write()
            .map_err(|_| encrypted_lock_poisoned("write"))?;
        if active
            .installed
            .manifest
            .generation_name()
            .map_err(replication_error)?
            != active_name
        {
            if active.installed.manifest.generation_digest == candidate.manifest.generation_digest {
                return Ok(encrypted_receipt(&active, false));
            }
            return Err(encrypted_refresh_race());
        }
        let previous_digest = active.installed.manifest.generation_digest.clone();
        let previous_head = active.installed.manifest.receiver.installed_head;
        active.installed = candidate.clone();
        active.owner = owner;
        Ok(ManagedReplicaRefreshReceipt {
            switched: true,
            previous_generation_digest: previous_digest,
            active_generation_digest: active.installed.manifest.generation_digest.clone(),
            previous_head,
            active_head: active.installed.manifest.receiver.installed_head,
        })
    }
}

fn open_generation_owner(
    config: &DatabaseConfig,
    runtime: &DatabaseRuntime,
    resources: &ResourceGovernor,
    reader: &Arc<LocalGenerationReader>,
    installed: &InstalledGeneration,
    context: &EncryptedGenerationContext,
) -> Result<EncryptedManagedReplicaQueryOwner> {
    validate_encrypted_generation_manifest(installed, context)?;
    let mut database_config = config.clone();
    database_config.data_dir = installed.path.join("database");
    let owner = EncryptedManagedReplicaQueryOwner::open(
        database_config,
        runtime.clone(),
        installed.manifest.receiver.installed_head,
        reader.clone(),
        resources.clone(),
    )?;
    if owner.commit_seq()? != installed.manifest.receiver.installed_head {
        return Err(corrupt_message(
            "encrypted managed query head differs from receiver authority",
        ));
    }
    Ok(owner)
}

fn require_current_name(
    reader: &LocalGenerationReader,
    installed: &InstalledGeneration,
) -> Result<()> {
    let current = reader
        .current_name()
        .map_err(replication_error)?
        .ok_or_else(|| encrypted_current_missing("opening"))?;
    if current
        != installed
            .manifest
            .generation_name()
            .map_err(replication_error)?
    {
        return Err(Error::CodedConflict {
            code: "REPLICA_CURRENT_CHANGED".into(),
            message: "encrypted managed replica current changed while opening".into(),
        });
    }
    Ok(())
}

fn encrypted_receipt(
    active: &EncryptedActiveGeneration,
    switched: bool,
) -> ManagedReplicaRefreshReceipt {
    let digest = active.installed.manifest.generation_digest.clone();
    let head = active.installed.manifest.receiver.installed_head;
    ManagedReplicaRefreshReceipt {
        switched,
        previous_generation_digest: digest.clone(),
        active_generation_digest: digest,
        previous_head: head,
        active_head: head,
    }
}

fn encrypted_current_missing(operation: &str) -> Error {
    corrupt_message(format!(
        "encrypted managed replica current disappeared while {operation}"
    ))
}

fn encrypted_refresh_race() -> Error {
    Error::CodedConflict {
        code: "REPLICA_REFRESH_RACE".into(),
        message: "another encrypted replica refresh advanced the active generation".into(),
    }
}

fn encrypted_lock_poisoned(operation: &str) -> Error {
    Error::RecoveryRequired {
        code: "ENCRYPTED_REPLICA_SERVICE_LOCK_POISONED".into(),
        message: format!("encrypted replica active generation {operation} lock is poisoned"),
    }
}
