use super::*;

pub struct ObjectSecurityHistoryChunk {
    proof: VerifiedSecuritySuccession,
    policy_generation: u64,
    policy_digest: [u8; 32],
    tenant: String,
    memory: SharedMemoryBudget,
    instance: Arc<instance::DatabaseInstance>,
    native_target: SecurityChainState,
    authority: [u8; 32],
    deadline: Deadline,
    identity: Arc<ChunkFence>,
    last: bool,
}
impl std::fmt::Debug for ObjectSecurityHistoryChunk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectSecurityHistoryChunk")
            .field("proof", &self.proof)
            .field("last", &self.last)
            .finish_non_exhaustive()
    }
}
impl ObjectSecurityHistoryChunk {
    pub fn proof<'a>(&'a self, database: &Database) -> Result<&'a VerifiedSecuritySuccession> {
        self.proof_for_host(database)
    }
    pub(super) fn proof_for_host(
        &self,
        database: &impl host::SecurityAnchorHost,
    ) -> Result<&VerifiedSecuritySuccession> {
        let resources = database.anchor_resources();
        if !self.identity.active.load(Ordering::Acquire) {
            return Err(rejected("history chunk recipe is no longer active"));
        }
        self.deadline.check().map_err(|_| Error::DeadlineExceeded)?;
        if !Arc::ptr_eq(&self.instance, resources.instance)
            || !self
                .memory
                .shares_account(resources.governor.retained_memory())
        {
            return Err(rejected(
                "history chunk belongs to another database instance",
            ));
        }
        let actual = host::native_anchor(database, &self.tenant, self.authority, self.deadline)?;
        if actual.security != self.native_target {
            return Err(rejected("history chunk native target changed"));
        }
        if !self.identity.active.load(Ordering::Acquire) {
            return Err(rejected("history chunk recipe was fenced"));
        }
        Ok(&self.proof)
    }
    pub fn policy_generation(&self) -> u64 {
        self.policy_generation
    }
    pub fn policy_digest(&self) -> [u8; 32] {
        self.policy_digest
    }
    pub fn is_last(&self) -> bool {
        self.last
    }
}

struct HistoryAttempt<'a> {
    history: &'a mut PreparedObjectSecurityHistory,
    complete: bool,
}
impl Drop for HistoryAttempt<'_> {
    fn drop(&mut self) {
        if !self.complete {
            self.history.poison();
        }
    }
}
impl PreparedObjectSecurityHistory {
    pub fn stats(&self) -> &ObjectSecurityHistoryStats {
        &self.stats
    }
    pub fn remaining_candidates(&self) -> usize {
        self.work.remaining_candidates()
    }
    pub fn remaining_io_bytes(&self) -> u64 {
        self.work.remaining_io_bytes()
    }
    pub fn is_complete(&self) -> bool {
        self.finished && !self.failed
    }

    /// Internal host rebind confirmation, consuming the completed recipe's
    /// original ledger. The independent guard is data, never a new permission.
    pub(in crate::engine::object_policy) fn confirm_control_guard(
        &mut self,
        database: &impl host::SecurityAnchorHost,
        guard: &cognivium_policy_floor::directory::DirectorySecurityAnchors,
    ) -> Result<()> {
        let mut attempt = HistoryAttempt {
            history: self,
            complete: false,
        };
        let result = (|| {
            let history = &mut *attempt.history;
            history.check_local(database)?;
            if !history.is_complete()
                || anchor::authority_digest(guard.authority()) != history.authority
            {
                return Err(rejected("control guard differs from completed history"));
            }
            history.check_source()?;
            let actual = guard
                .refresh_tenant(history.policy.tenant(), &mut history.work)
                .map_err(activation::source_error)?;
            if actual.state.security != history.target
                || actual.state.policy_generation != history.policy.generation()
                || actual.state.policy_digest != history.policy.digest()
            {
                return Err(activation::staged());
            }
            history.check_local(database)?;
            history.check_source()
        })();
        attempt.complete = result.is_ok();
        result
    }

    pub fn next_chunk(
        &mut self,
        database: &Database,
    ) -> Result<Option<ObjectSecurityHistoryChunk>> {
        self.next_chunk_for_host(database)
    }
    pub(in crate::engine::object_policy) fn next_chunk_for_host(
        &mut self,
        database: &impl host::SecurityAnchorHost,
    ) -> Result<Option<ObjectSecurityHistoryChunk>> {
        let mut attempt = HistoryAttempt {
            history: self,
            complete: false,
        };
        let result = attempt.history.next_inner(database);
        attempt.complete = result.is_ok();
        result
    }

    fn next_inner(
        &mut self,
        database: &impl host::SecurityAnchorHost,
    ) -> Result<Option<ObjectSecurityHistoryChunk>> {
        self.check_local(database)?;
        if self.pending.is_some() {
            return Err(rejected(
                "history chunk must be independently confirmed before advancing",
            ));
        }
        self.check_source()?;
        self.check_local(database)?;
        if self.finished {
            return Ok(None);
        }
        let count = usize::try_from(
            self.target
                .generation
                .checked_sub(self.progress.generation)
                .ok_or_else(|| rejected("history progress is ahead of target"))?,
        )
        .map_err(|_| rejected("history progress exceeds address space"))?
        .min(MAXIMUM_SUCCESSION_STEPS);
        self.work
            .ensure_candidates(
                count
                    .checked_mul(2)
                    .ok_or_else(|| rejected("chunk work overflows"))?,
            )
            .map_err(work_error)?;
        let resources = database.anchor_resources();
        let memory = resources.governor.retained_memory();
        let _buffer_owner = memory
            .reserve(SUCCESSION_OWNER_BYTES)
            .map_err(crate::wal::map_error)?;
        let mut steps = Vec::new();
        steps
            .try_reserve_exact(count)
            .map_err(|_| rejected("chunk allocation failed"))?;
        let mut current = self.progress;
        let mut policy = self.progress_policy;
        for _ in 0..count {
            self.work.consume_candidates(1).map_err(work_error)?;
            let record = self
                .cursor
                .as_mut()
                .ok_or_else(|| rejected("history cursor is unavailable"))?
                .next()
                .transpose()
                .map_err(spool_error)?
                .ok_or_else(|| rejected("authenticated history spool is truncated"))?;
            let row = codec::decode(self.policy.tenant(), &record, self.hash, current)?;
            self.hash = row.next;
            current = row.current;
            policy = (row.policy_generation, row.step.policy_digest);
            steps.push(row.step);
        }
        let last = current == self.target;
        if last {
            self.work.consume_candidates(1).map_err(work_error)?;
            if self.hash != self.terminal
                || self
                    .cursor
                    .as_mut()
                    .ok_or_else(|| rejected("history cursor is unavailable"))?
                    .next()
                    .transpose()
                    .map_err(spool_error)?
                    .is_some()
            {
                return Err(rejected(
                    "authenticated history spool has a bad terminator or excess rows",
                ));
            }
            if policy != (self.policy.generation(), self.policy.digest()) {
                return Err(rejected("history target policy differs"));
            }
        }
        self.check_io()?;
        let proof = verify_security_succession(
            self.policy.tenant(),
            Some(self.progress),
            current,
            &steps,
            memory,
            &mut self.work,
        )
        .map_err(succession_error)?;
        self.check_local(database)?;
        self.pending = Some((current, policy.0, policy.1));
        Ok(Some(ObjectSecurityHistoryChunk {
            proof,
            policy_generation: policy.0,
            policy_digest: policy.1,
            tenant: self.policy.tenant().into(),
            memory: memory.clone(),
            instance: resources.instance.clone(),
            native_target: self.target,
            authority: self.authority,
            deadline: self.work.deadline(),
            identity: self.identity.clone(),
            last,
        }))
    }

    /// Confirms progress using the configured provider's fresh receipt. A
    /// caller/body's assertion that it published the chunk is never sufficient.
    pub fn acknowledge_published(
        &mut self,
        database: &Database,
        chunk: ObjectSecurityHistoryChunk,
    ) -> Result<()> {
        self.acknowledge_for_host(database, chunk)
    }
    pub(super) fn acknowledge_for_host(
        &mut self,
        database: &impl host::SecurityAnchorHost,
        chunk: ObjectSecurityHistoryChunk,
    ) -> Result<()> {
        let mut attempt = HistoryAttempt {
            history: self,
            complete: false,
        };
        let result = attempt.history.acknowledge_inner(database, &chunk);
        attempt.complete = result.is_ok();
        result
    }
    /// Publishes this native-authenticated chunk to the same host-selected
    /// provider using the recipe's original ledger. It grants no active lease.
    pub fn publish_chunk(
        &mut self,
        database: &Database,
        source: &Arc<cognivium_policy_floor::directory::DirectorySecurityAnchors>,
        chunk: ObjectSecurityHistoryChunk,
    ) -> Result<cognivium_policy_floor::directory::AnchorPublication> {
        self.publish_for_host(database, source, chunk)
    }
    pub(in crate::engine::object_policy) fn publish_for_host(
        &mut self,
        database: &impl host::SecurityAnchorHost,
        source: &Arc<cognivium_policy_floor::directory::DirectorySecurityAnchors>,
        chunk: ObjectSecurityHistoryChunk,
    ) -> Result<cognivium_policy_floor::directory::AnchorPublication> {
        let mut attempt = HistoryAttempt {
            history: self,
            complete: false,
        };
        let result = attempt.history.publish_inner(database, source, chunk);
        attempt.complete = result.is_ok();
        result
    }
    fn publish_inner(
        &mut self,
        database: &impl host::SecurityAnchorHost,
        source: &Arc<cognivium_policy_floor::directory::DirectorySecurityAnchors>,
        chunk: ObjectSecurityHistoryChunk,
    ) -> Result<cognivium_policy_floor::directory::AnchorPublication> {
        (|| {
            self.check_local(database)?;
            let provider: Arc<dyn PolicyFloorProvider> = source.clone();
            if !Arc::ptr_eq(&self.provider, &provider)
                || anchor::authority_digest(source.authority()) != self.authority
                || !source
                    .shares_memory_account(database.anchor_resources().governor.retained_memory())
            {
                return Err(rejected(
                    "history publisher is not the selected provider or authority",
                ));
            }
            chunk.proof_for_host(database)?;
            if !Arc::ptr_eq(&self.identity, &chunk.identity)
                || self.pending
                    != Some((
                        chunk.proof.target(),
                        chunk.policy_generation,
                        chunk.policy_digest,
                    ))
            {
                return Err(rejected(
                    "history publication belongs to another recipe or chunk",
                ));
            }
            self.check_source()?;
            let target = cognivium_policy_floor::directory::AnchorState {
                policy_generation: chunk.policy_generation,
                policy_digest: chunk.policy_digest,
                security: chunk.proof.target(),
            };
            let publication = source
                .compare_and_publish(self.policy.tenant(), target, &chunk.proof, &mut self.work)
                .map_err(activation::source_error)?;
            database.anchor_published();
            self.check_local(database)
                .map_err(activation::after_publication_error)?;
            self.acknowledge_inner(database, &chunk)?;
            Ok(publication)
        })()
    }
    fn acknowledge_inner(
        &mut self,
        database: &impl host::SecurityAnchorHost,
        chunk: &ObjectSecurityHistoryChunk,
    ) -> Result<()> {
        self.check_local(database)?;
        chunk.proof_for_host(database)?;
        if !Arc::ptr_eq(&self.identity, &chunk.identity)
            || self.pending
                != Some((
                    chunk.proof.target(),
                    chunk.policy_generation,
                    chunk.policy_digest,
                ))
        {
            return Err(rejected(
                "history acknowledgement belongs to another recipe or chunk",
            ));
        }
        self.check_source_at(
            chunk.proof.target(),
            (chunk.policy_generation, chunk.policy_digest),
        )?;
        self.check_local(database)?;
        self.progress = chunk.proof.target();
        self.progress_policy = (chunk.policy_generation, chunk.policy_digest);
        self.pending = None;
        if chunk.last {
            self.finished = true;
            drop(self.cursor.take());
        }
        Ok(())
    }
    pub(super) fn check_local(&self, database: &impl host::SecurityAnchorHost) -> Result<()> {
        if self.failed {
            return Err(rejected(
                "history recipe is fenced after a failed operation",
            ));
        }
        self.work.check_deadline().map_err(work_error)?;
        if chain_state(host::verify_policy(
            database,
            &self.policy,
            self.work.deadline(),
        )?) != self.target
            || host::native_anchor(
                database,
                self.policy.tenant(),
                self.authority,
                self.work.deadline(),
            )?
            .security
                != self.target
        {
            return Err(rejected(
                "history recipe native target or authority changed",
            ));
        }
        Ok(())
    }
    pub(super) fn check_source(&self) -> Result<()> {
        self.check_source_at(self.progress, self.progress_policy)
    }
    fn check_source_at(&self, expected: SecurityChainState, policy: (u64, [u8; 32])) -> Result<()> {
        let floor = self
            .provider
            .current_floor(self.policy.tenant(), absolute(self.work.deadline()))
            .map_err(active::floor_error)?;
        floor.validate().map_err(active::floor_error)?;
        if floor.invalidation_epoch != self.epoch
            || floor.policy_generation != policy.0
            || floor.policy_digest != policy.1
            || floor.security
                != Some(cognivium_policy_floor::SecurityStateFloor {
                    generation: expected.generation,
                    digest: expected.digest,
                })
        {
            return Err(rejected(
                "independent history progress or invalidation epoch changed",
            ));
        }
        Ok(())
    }
    pub(super) fn check_io(&self) -> Result<()> {
        let io = self.telemetry.snapshot().map_err(spool_error)?;
        let total = io
            .data_read_bytes
            .checked_add(io.data_write_bytes)
            .ok_or_else(|| rejected("spool I/O telemetry overflows"))?;
        if total > self.stats.scratch_io_precharged_bytes {
            return Err(rejected("spool I/O exceeded its admitted upper bound"));
        }
        Ok(())
    }
    fn poison(&mut self) {
        self.identity.active.store(false, Ordering::Release);
        self.failed = true;
        self.pending = None;
        drop(self.cursor.take());
    }
}
