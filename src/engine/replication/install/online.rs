use std::ops::Deref;
use std::sync::{Arc, RwLock};

use cognivium_common::Digest;
use cognivium_replication_local::{
    GenerationReclamationReceipt, InstalledGeneration, LocalGenerationReader, LocalGenerationStore,
};
use cognivium_resource_governor::ResourceGovernor;
use cognivium_resource_governor::ResourceGovernorSnapshot;

use super::super::*;
use super::generation::ManagedGenerationRuntime;
use super::scrub::{
    ManagedReplicaScrubReceipt, ManagedReplicaScrubStatus, ManagedReplicaScrubber,
    ReplicationScrubConfig,
};

#[derive(Debug, Clone)]
pub struct ManagedReplicaQueryLease {
    database: Arc<Database>,
    generation_digest: Digest,
    installed_head: u64,
}

impl ManagedReplicaQueryLease {
    pub fn database(&self) -> &Arc<Database> {
        &self.database
    }

    pub fn generation_digest(&self) -> &Digest {
        &self.generation_digest
    }

    pub const fn installed_head(&self) -> u64 {
        self.installed_head
    }
}

impl Deref for ManagedReplicaQueryLease {
    type Target = Database;

    fn deref(&self) -> &Self::Target {
        &self.database
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ManagedReplicaRefreshReceipt {
    pub switched: bool,
    pub previous_generation_digest: Digest,
    pub active_generation_digest: Digest,
    pub previous_head: u64,
    pub active_head: u64,
}

#[derive(Debug)]
struct ActiveGeneration {
    installed: InstalledGeneration,
    database: Arc<Database>,
}

/// Owns the single online-service lease and atomically advances query leases.
#[derive(Debug)]
pub struct ManagedReplicaService {
    config: DatabaseConfig,
    runtime: DatabaseRuntime,
    resources: ResourceGovernor,
    reader: Arc<LocalGenerationReader>,
    active: RwLock<ActiveGeneration>,
    scrubber: ManagedReplicaScrubber,
}

impl ManagedReplicaService {
    pub fn open(config: DatabaseConfig) -> Result<Self> {
        Self::open_with_runtime(config, DatabaseRuntime::default())
    }

    pub fn open_with_runtime(config: DatabaseConfig, runtime: DatabaseRuntime) -> Result<Self> {
        if config.access_mode != DatabaseAccessMode::ReadOnlyReplica {
            return Err(Error::InvalidInput(
                "managed replica online service requires ReadOnlyReplica access mode".into(),
            ));
        }
        let root_io = runtime.acquire_existing_directory(&config.data_dir, &config.resources.io)?;
        let resources = ResourceGovernor::with_device_io(config.resources.clone(), root_io.clone())
            .map_err(resource_error)?;
        let integrity_registry = runtime.integrity_tree_registry();
        let generation_runtime = ManagedGenerationRuntime::new(
            &config.replication_generation,
            &resources,
            integrity_registry.clone(),
        )?;
        let scrubber = ManagedReplicaScrubber::new(
            config.replication_scrub,
            config.replication,
            &config.replication_generation,
            &resources,
            integrity_registry,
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
                Error::IncompatibleFormat("managed replica has no current generation".into())
            })?;
        let database = Arc::new(Database::open_managed_generation(
            config.clone(),
            runtime.clone(),
            &installed,
            Some(reader.clone()),
            Some(resources.clone()),
        )?);
        let current = reader
            .current_name()
            .map_err(replication_error)?
            .ok_or_else(|| corrupt_message("managed replica current disappeared while opening"))?;
        if current
            != installed
                .manifest
                .generation_name()
                .map_err(replication_error)?
        {
            return Err(current_changed());
        }
        Ok(Self {
            config,
            runtime,
            resources,
            reader,
            active: RwLock::new(ActiveGeneration {
                installed,
                database,
            }),
            scrubber,
        })
    }

    pub fn acquire(&self) -> Result<ManagedReplicaQueryLease> {
        let active = self.active.read().map_err(|_| lock_poisoned("read"))?;
        Ok(ManagedReplicaQueryLease {
            database: active.database.clone(),
            generation_digest: active.installed.manifest.generation_digest.clone(),
            installed_head: active.installed.manifest.receiver.installed_head,
        })
    }

    pub fn scrub_config(&self) -> ReplicationScrubConfig {
        self.scrubber.config()
    }

    pub fn scrub_status(&self) -> Result<ManagedReplicaScrubStatus> {
        self.scrubber.status()
    }

    pub fn resource_snapshot(&self) -> Result<ResourceGovernorSnapshot> {
        self.resources.snapshot().map_err(resource_error)
    }

    /// Executes one bounded scrub unit while holding the active-generation
    /// read fence. Refresh can publish concurrently, but route activation and
    /// old-generation reclamation cannot overtake this proof.
    pub fn run_scrub_batch(&self) -> Result<ManagedReplicaScrubReceipt> {
        let active = self.active.read().map_err(|_| lock_poisoned("read"))?;
        self.scrubber.run_batch(&self.reader, &active.installed)
    }

    pub fn refresh(&self) -> Result<ManagedReplicaRefreshReceipt> {
        let (previous, active_name) = {
            let active = self.active.read().map_err(|_| lock_poisoned("read"))?;
            let active_name = active
                .installed
                .manifest
                .generation_name()
                .map_err(replication_error)?;
            (active.installed.clone(), active_name)
        };
        let observed_name = self
            .reader
            .current_name()
            .map_err(replication_error)?
            .ok_or_else(|| corrupt_message("managed replica current disappeared while serving"))?;
        if observed_name == active_name {
            let active = self.active.read().map_err(|_| lock_poisoned("read"))?;
            if active.installed.manifest.generation_digest == previous.manifest.generation_digest {
                return Ok(receipt(&active, false));
            }
            return Err(refresh_race());
        }
        let chain = self
            .reader
            .chain_after(&previous.manifest.generation_digest)
            .map_err(replication_error)?;
        if chain.is_empty() {
            return Err(refresh_race());
        }
        let mut parent = &previous;
        for generation in &chain {
            validate_transition(parent, generation)?;
            parent = generation;
        }
        let candidate = chain
            .last()
            .ok_or_else(|| corrupt_message("managed replica transition chain is empty"))?;

        let database = Arc::new(Database::open_managed_generation(
            self.config.clone(),
            self.runtime.clone(),
            candidate,
            Some(self.reader.clone()),
            Some(self.resources.clone()),
        )?);
        let current_name = self
            .reader
            .current_name()
            .map_err(replication_error)?
            .ok_or_else(|| {
                corrupt_message("managed replica current disappeared while refreshing")
            })?;
        let candidate_name = candidate
            .manifest
            .generation_name()
            .map_err(replication_error)?;
        if current_name != candidate_name {
            return Err(current_changed());
        }

        let mut active = self.active.write().map_err(|_| lock_poisoned("write"))?;
        if active
            .installed
            .manifest
            .generation_name()
            .map_err(replication_error)?
            != active_name
        {
            if active.installed.manifest.generation_digest == candidate.manifest.generation_digest {
                return Ok(receipt(&active, false));
            }
            return Err(refresh_race());
        }
        let previous_digest = active.installed.manifest.generation_digest.clone();
        let previous_head = active.installed.manifest.receiver.installed_head;
        active.installed = candidate.clone();
        active.database = database;
        Ok(ManagedReplicaRefreshReceipt {
            switched: true,
            previous_generation_digest: previous_digest,
            active_generation_digest: active.installed.manifest.generation_digest.clone(),
            previous_head,
            active_head: active.installed.manifest.receiver.installed_head,
        })
    }

    /// Reclaims namespace-verified, non-current generations for which no
    /// process holds a database read lease. Publication contention is returned
    /// as a retryable error and never affects the active query database.
    pub fn reclaim_retired(&self, max_generations: usize) -> Result<GenerationReclamationReceipt> {
        let active_name = self
            .active
            .read()
            .map_err(|_| lock_poisoned("read"))?
            .installed
            .manifest
            .generation_name()
            .map_err(replication_error)?;
        let root_io = self
            .runtime
            .acquire_existing_directory(&self.config.data_dir, &self.config.resources.io)?;
        LocalGenerationStore::reclaim_retired_at(
            &self.config.data_dir,
            root_io,
            self.config.replication,
            max_generations,
            &active_name,
        )
        .map_err(replication_error)
    }
}

pub(super) fn validate_transition(
    current: &InstalledGeneration,
    candidate: &InstalledGeneration,
) -> Result<()> {
    let from = &current.manifest.receiver;
    let to = &candidate.manifest.receiver;
    if candidate.manifest.parent_generation_digest.as_ref()
        != Some(&current.manifest.generation_digest)
        || to.installed_head <= from.installed_head
        || to.seed != from.seed
        || to.source_id != from.source_id
        || to.term != from.term
        || to.revision <= from.revision
        || (current.manifest.validation_context_digest.is_some()
            && candidate.manifest.validation_context_digest.is_none())
    {
        return Err(Error::CodedConflict {
            code: "REPLICA_GENERATION_TRANSITION".into(),
            message: "candidate generation does not directly and monotonically extend the active generation".into(),
        });
    }
    Ok(())
}

fn receipt(active: &ActiveGeneration, switched: bool) -> ManagedReplicaRefreshReceipt {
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

fn current_changed() -> Error {
    Error::CodedConflict {
        code: "REPLICA_CURRENT_CHANGED".into(),
        message: "managed replica current changed while the candidate was opening".into(),
    }
}

fn refresh_race() -> Error {
    Error::CodedConflict {
        code: "REPLICA_REFRESH_RACE".into(),
        message: "another refresh advanced the active generation".into(),
    }
}

fn lock_poisoned(operation: &str) -> Error {
    Error::RecoveryRequired {
        code: "REPLICA_SERVICE_LOCK_POISONED".into(),
        message: format!("managed replica active generation {operation} lock is poisoned"),
    }
}
