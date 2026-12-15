use super::*;
use super::{disk::ObservedHead, task::Task};
use arc_swap::ArcSwapOption;
const OPERATION_BYTES: usize = 128 * 1024;
const SLOT_BYTES: usize = 4096;
struct Snapshot {
    head: ObservedHead,
    expires: Instant,
    _owner: MemoryReservation,
}
struct Slot {
    snapshot: ArcSwapOption<Snapshot>,
    gate: ExclusiveGate,
    available: AtomicBool,
    epoch: AtomicU64,
    _owner: MemoryReservation,
}
struct Attempt<'a> {
    slot: &'a Slot,
    complete: bool,
}
impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        if !self.complete {
            self.slot.invalidate();
        }
    }
}
impl Slot {
    fn invalidate(&self) {
        self.available.store(false, Ordering::Release);
        let _ = self
            .epoch
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1));
    }
    fn known(&self) -> Result<Option<ObservedHead>> {
        Ok(self.snapshot.load_full().map(|s| s.head))
    }
}
pub struct DirectorySecurityAnchors {
    config: DirectoryAnchorConfig,
    root: disk::Root,
    memory: SharedMemoryBudget,
    governor: DeviceIoGovernor,
    slots: RwLock<BTreeMap<[u8; 32], Arc<Slot>>>,
    healthy: AtomicBool,
    epoch: AtomicU64,
    hooks: faults::Hooks,
    _owner: MemoryReservation,
}
impl std::fmt::Debug for DirectorySecurityAnchors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DirectorySecurityAnchors")
            .field("healthy", &self.healthy.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}
impl DirectorySecurityAnchors {
    /// Existing-only host open. It does not initialize any tenant or refresh
    /// cache entries, and is safe to use when mounting an existing authority.
    pub fn open(
        config: DirectoryAnchorConfig,
        memory: SharedMemoryBudget,
        governor: DeviceIoGovernor,
        work: &mut ResourceBudget,
    ) -> Result<Self> {
        Self::build(config, memory, governor, work, false)
    }
    /// Explicit trusted-host source initialization. The private source root
    /// must already exist. Never call this from automatic database recovery.
    pub fn initialize(
        config: DirectoryAnchorConfig,
        memory: SharedMemoryBudget,
        governor: DeviceIoGovernor,
        work: &mut ResourceBudget,
    ) -> Result<Self> {
        Self::build(config, memory, governor, work, true)
    }
    fn build(
        config: DirectoryAnchorConfig,
        memory: SharedMemoryBudget,
        governor: DeviceIoGovernor,
        work: &mut ResourceBudget,
        initialize: bool,
    ) -> Result<Self> {
        work.check_deadline().map_err(stable)?;
        work.ensure_io(4096).map_err(stable)?;
        let operation_governor = if initialize {
            governor.capture_write_operation().map_err(stable)?
        } else {
            governor.clone()
        };
        work.tighten_deadline(
            operation_governor
                .operation_deadline(work.deadline())
                .map_err(stable)?,
        );
        let owner = memory.reserve(64 * 1024).map_err(stable)?;
        let _transient = memory.reserve(OPERATION_BYTES).map_err(stable)?;
        let hooks = faults::Hooks::from_config(&config);
        let root = disk::Root::open(
            &config,
            &mut Task {
                governor: &operation_governor,
                work,
            },
            initialize,
            &hooks,
        )?;
        Ok(Self {
            config,
            root,
            memory,
            governor,
            slots: RwLock::new(BTreeMap::new()),
            healthy: AtomicBool::new(true),
            epoch: AtomicU64::new(0),
            hooks,
            _owner: owner,
        })
    }
    pub fn authority(&self) -> &str {
        &self.config.authority
    }
    pub fn shares_memory_account(&self, memory: &SharedMemoryBudget) -> bool {
        self.memory.shares_account(memory)
    }
    fn slot(&self, tenant: &str) -> Result<Arc<Slot>> {
        if !valid_identity(tenant) {
            return Err(AnchorError::InvalidConfiguration);
        }
        let key = codec::key(tenant);
        if let Some(s) = self
            .slots
            .try_read()
            .map_err(|_| AnchorError::Busy)?
            .get(&key)
        {
            return Ok(s.clone());
        }
        let owner = self.memory.reserve(SLOT_BYTES).map_err(stable)?;
        let mut slots = self.slots.try_write().map_err(|_| AnchorError::Busy)?;
        if let Some(s) = slots.get(&key) {
            return Ok(s.clone());
        }
        if slots.len() == MAXIMUM_TENANTS {
            return Err(AnchorError::CapacityExceeded);
        }
        let s = Arc::new(Slot {
            snapshot: ArcSwapOption::empty(),
            gate: ExclusiveGate::default(),
            available: AtomicBool::new(false),
            epoch: AtomicU64::new(0),
            _owner: owner,
        });
        slots.insert(key, s.clone());
        Ok(s)
    }
    fn verify_root(&self, t: &mut Task<'_>) -> Result<()> {
        let result = self.root.verify(&self.config.authority, t);
        if matches!(
            result,
            Err(AnchorError::IdentityChanged
                | AnchorError::InvalidSource
                | AnchorError::SourceUnavailable)
        ) {
            self.healthy.store(false, Ordering::Release);
            let _ = self
                .epoch
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1));
        }
        result
    }
    fn operation(
        &self,
        tenant: &str,
        work: &mut ResourceBudget,
        mutating: bool,
        op: impl FnOnce(&mut Task<'_>, Option<ObservedHead>) -> Result<(ObservedHead, bool)>,
    ) -> Result<AnchorPublication> {
        work.check_deadline().map_err(stable)?;
        work.ensure_io(4096).map_err(stable)?;
        let operation_governor = if mutating {
            self.governor.capture_write_operation().map_err(stable)?
        } else {
            self.governor.clone()
        };
        work.tighten_deadline(
            operation_governor
                .operation_deadline(work.deadline())
                .map_err(stable)?,
        );
        let _transient = self.memory.reserve(OPERATION_BYTES).map_err(stable)?;
        let slot = self.slot(tenant)?;
        let _gate = slot.gate.try_acquire().ok_or(AnchorError::Busy)?;
        let mut attempt = Attempt {
            slot: &slot,
            complete: false,
        };
        let owner = self.memory.reserve(SLOT_BYTES).map_err(stable)?;
        let known = slot.known()?;
        let observed = Instant::now();
        let mut t = Task {
            governor: &operation_governor,
            work,
        };
        self.verify_root(&mut t)?;
        let (head, already_current) = op(&mut t, known)?;
        let finish = (|| {
            self.verify_root(&mut t)?;
            if let Some(k) = known {
                k.successor(head)?;
            }
            t.check()?;
            if Instant::now() >= observed + self.config.freshness
                || slot.epoch.load(Ordering::Acquire) == u64::MAX
                || self.epoch.load(Ordering::Acquire) == u64::MAX
            {
                return Err(AnchorError::SourceUnavailable);
            }
            self.hooks.hit(faults::FaultPoint::BeforeCacheInstall)?;
            slot.snapshot.store(Some(Arc::new(Snapshot {
                head,
                expires: observed + self.config.freshness,
                _owner: owner,
            })));
            slot.available.store(true, Ordering::Release);
            self.healthy.store(true, Ordering::Release);
            self.hooks.hit(faults::FaultPoint::CacheInstalled)?;
            t.check()?;
            Ok(())
        })();
        finish.map_err(|error| {
            if mutating {
                AnchorError::PublicationUncertain
            } else {
                error
            }
        })?;
        attempt.complete = true;
        Ok(AnchorPublication {
            revision: head.head.revision,
            digest: head.head.digest,
            state: head.head.state,
            already_current,
        })
    }
    /// Host refresh; request paths only use current_floor / verify_current.
    pub fn refresh_tenant(
        &self,
        tenant: &str,
        work: &mut ResourceBudget,
    ) -> Result<AnchorPublication> {
        self.operation(tenant, work, false, |t, known| {
            self.root
                .refresh(&self.config.authority, tenant, known, t)
                .map(|h| (h, true))
        })
    }
    /// Explicit host bootstrap, never an automatic repair of a missing HEAD.
    /// Reads a pending immutable seed; this data grants no active permission.
    /// A completed READY or a noninitial HEAD cannot enter this recovery path.
    pub fn pending_bootstrap_seed(
        &self,
        tenant: &str,
        work: &mut ResourceBudget,
    ) -> Result<Option<AnchorState>> {
        work.check_deadline().map_err(stable)?;
        work.ensure_io(4096).map_err(stable)?;
        work.tighten_deadline(
            self.governor
                .operation_deadline(work.deadline())
                .map_err(stable)?,
        );
        let _transient = self.memory.reserve(OPERATION_BYTES).map_err(stable)?;
        let slot = self.slot(tenant)?;
        let _gate = slot.gate.try_acquire().ok_or(AnchorError::Busy)?;
        let mut attempt = Attempt {
            slot: &slot,
            complete: false,
        };
        let mut t = Task {
            governor: &self.governor,
            work,
        };
        self.verify_root(&mut t)?;
        let seed = self
            .root
            .pending_seed(&self.config.authority, tenant, &mut t)?;
        if seed.is_some() && slot.known()?.is_some() {
            return Err(AnchorError::SuccessionRejected);
        }
        self.verify_root(&mut t)?;
        t.check()?;
        attempt.complete = true;
        Ok(seed)
    }
    /// Explicit host bootstrap, never an automatic repair of a missing HEAD.
    pub fn bootstrap_tenant(
        &self,
        tenant: &str,
        state: AnchorState,
        work: &mut ResourceBudget,
    ) -> Result<AnchorPublication> {
        state.validate()?;
        self.operation(tenant, work, true, |t, known| {
            self.root
                .bootstrap(&self.config, tenant, state, known, t, &self.hooks)
        })
    }
    pub fn compare_and_publish(
        &self,
        tenant: &str,
        target: AnchorState,
        proof: &VerifiedSecuritySuccession,
        work: &mut ResourceBudget,
    ) -> Result<AnchorPublication> {
        target.validate()?;
        if !proof.shares_memory_account(&self.memory) {
            return Err(AnchorError::SuccessionRejected);
        }
        self.operation(tenant, work, true, |t, known| {
            self.root.publish(
                &self.config,
                tenant,
                disk::ForwardPublication { target, proof },
                known,
                t,
                &self.hooks,
            )
        })
    }
    /// Returns the full canonical source head and its original floor from one
    /// validated cache snapshot. This path performs no filesystem I/O.
    pub fn cached_anchor_state(
        &self,
        tenant: &str,
        deadline: Instant,
    ) -> std::result::Result<CachedAnchorState, FloorError> {
        crate::check_deadline(deadline)?;
        if !valid_identity(tenant) {
            return Err(FloorError::InvalidConfiguration);
        }
        if !self.healthy.load(Ordering::Acquire) {
            return Err(FloorError::Unavailable);
        }
        let root_epoch = self.epoch.load(Ordering::Acquire);
        let slots = self.slots.try_read().map_err(|_| FloorError::Busy)?;
        let slot = slots
            .get(&codec::key(tenant))
            .ok_or(FloorError::TenantUnavailable)?;
        let epoch = slot.epoch.load(Ordering::Acquire);
        if !slot.available.load(Ordering::Acquire) {
            return Err(FloorError::Unavailable);
        }
        let s = slot.snapshot.load_full().ok_or(FloorError::Unavailable)?;
        let state = s.head.head.state;
        state.validate().map_err(|_| FloorError::Unavailable)?;
        let receipt = PolicyFloor {
            catalog_generation: s.head.head.revision,
            catalog_digest: s.head.head.digest,
            policy_generation: s.head.head.state.policy_generation,
            policy_digest: s.head.head.state.policy_digest,
            security: Some(SecurityStateFloor {
                generation: s.head.head.state.security.generation,
                digest: s.head.head.state.security.digest,
            }),
            invalidation_epoch: root_epoch
                .checked_add(epoch)
                .filter(|n| *n < u64::MAX)
                .ok_or(FloorError::Unavailable)?,
            valid_until: s.expires,
        };
        if !self.healthy.load(Ordering::Acquire)
            || self.epoch.load(Ordering::Acquire) != root_epoch
            || !slot.available.load(Ordering::Acquire)
            || slot.epoch.load(Ordering::Acquire) != epoch
        {
            return Err(FloorError::Unavailable);
        }
        receipt.validate()?;
        crate::check_deadline(deadline)?;
        Ok(CachedAnchorState {
            floor: receipt,
            state,
        })
    }
}
impl PolicyFloorProvider for DirectorySecurityAnchors {
    fn current_floor(
        &self,
        tenant: &str,
        deadline: Instant,
    ) -> std::result::Result<PolicyFloor, FloorError> {
        self.cached_anchor_state(tenant, deadline)
            .map(|snapshot| snapshot.floor)
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
