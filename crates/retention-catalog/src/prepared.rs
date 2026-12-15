//! Non-cloneable, revision-bound allocation admission; not durable wire data.
use super::*;
use memory::StoredRecord;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Register,
    Ready,
    Failed,
}

#[derive(Debug)]
pub struct PreparedRetentionCatalogMutation {
    identity: Arc<Retained<()>>,
    revision: u64,
    limits: RetentionCatalogLimits,
    kind: Kind,
    candidate: StoredRecord,
    summary: RetentionCatalogSummary,
}

impl PreparedRetentionCatalogMutation {
    pub fn matches_register(&self, record: &RetentionGenerationRecord) -> bool {
        self.kind == Kind::Register && self.candidate.record == *record
    }
    pub fn matches_ready(&self, record: &RetentionGenerationRecord) -> bool {
        self.kind == Kind::Ready && self.candidate.record == *record
    }
    pub fn matches_failed(&self, generation: Generation, code: &str) -> bool {
        self.kind == Kind::Failed
            && self.candidate.descriptor.generation == generation
            && self.candidate.failure_code.as_deref() == Some(code)
    }
}

impl RetentionCatalog {
    pub fn prepare_register(
        &self,
        record: &RetentionGenerationRecord,
    ) -> Result<PreparedRetentionCatalogMutation> {
        validate_record(record)?;
        if record.state != RetentionLifecycleState::Building {
            return Err(transition("new retention generation must start building"));
        }
        let state = self.read()?;
        Self::validate_insertion(&state, record.descriptor.generation)?;
        self.prepare_clone(
            &state,
            record,
            Kind::Register,
            state.summary.inserted(record)?,
            memory::record_bytes(record)?,
            |_| {},
        )
    }

    /// Direct Ready publication or replacement of exactly its frozen Building identity.
    pub fn prepare_ready(
        &self,
        record: &RetentionGenerationRecord,
    ) -> Result<PreparedRetentionCatalogMutation> {
        self.prepare_ready_inner(record, true)
    }

    pub(super) fn prepare_insert_ready(
        &self,
        record: &RetentionGenerationRecord,
    ) -> Result<PreparedRetentionCatalogMutation> {
        self.prepare_ready_inner(record, false)
    }

    fn prepare_ready_inner(
        &self,
        record: &RetentionGenerationRecord,
        replace_building: bool,
    ) -> Result<PreparedRetentionCatalogMutation> {
        validate_record(record)?;
        if record.state != RetentionLifecycleState::Ready {
            return Err(transition("published retention generation must be ready"));
        }
        let state = self.read()?;
        let summary = match state.entries.get(&record.descriptor.generation) {
            None => {
                Self::validate_insertion(&state, record.descriptor.generation)?;
                state.summary.inserted(record)?
            }
            Some(building) => {
                if !replace_building {
                    return Err(StableError::new(
                        "RETENTION_GENERATION_EXISTS",
                        "retention generation already exists",
                    ));
                }
                validate_record(building)?;
                if building.state != RetentionLifecycleState::Building
                    || building.descriptor != record.descriptor
                    || building.provider_config != record.provider_config
                    || building.target_seq != record.target_seq
                {
                    return Err(transition(
                        "ready generation changed its frozen build identity",
                    ));
                }
                ready_summary(
                    state.summary,
                    record.artifact.as_ref().ok_or_else(missing)?.total_bytes,
                )?
            }
        };
        self.prepare_clone(
            &state,
            record,
            Kind::Ready,
            summary,
            memory::record_bytes(record)?,
            |_| {},
        )
    }

    pub fn prepare_failed(
        &self,
        generation: Generation,
        code: &str,
    ) -> Result<PreparedRetentionCatalogMutation> {
        validate_failure_code(code)?;
        let state = self.read()?;
        let old = state.entries.get(&generation).ok_or_else(missing)?;
        validate_record(old)?;
        if !matches!(
            old.state,
            RetentionLifecycleState::Building | RetentionLifecycleState::Ready
        ) {
            return Err(transition(
                "only building or ready retention generations can fail",
            ));
        }
        let summary = state
            .summary
            .next_revision()?
            .transitioned(old.state, RetentionLifecycleState::Failed)?;
        let charge = memory::record_bytes_with(old, old.artifact.as_ref(), Some(code.len()))?;
        self.prepare_clone(&state, old, Kind::Failed, summary, charge, |candidate| {
            candidate.state = RetentionLifecycleState::Failed;
            candidate.failure_code = Some(code.to_owned());
        })
    }

    pub(super) fn prepare_mark_ready(
        &self,
        generation: Generation,
        watermark: RetentionWatermark,
        artifact: &RetentionArtifactBinding,
    ) -> Result<PreparedRetentionCatalogMutation> {
        let state = self.read()?;
        let old = state.entries.get(&generation).ok_or_else(missing)?;
        validate_record(old)?;
        if old.state != RetentionLifecycleState::Building {
            return Err(transition(
                "only a building retention generation can become ready",
            ));
        }
        validate_artifact_parts(&old.descriptor, old.target_seq, watermark, artifact)?;
        let summary = ready_summary(state.summary, artifact.total_bytes)?;
        let charge = memory::record_bytes_with(old, Some(artifact), None)?;
        self.prepare_clone(&state, old, Kind::Ready, summary, charge, |candidate| {
            candidate.state = RetentionLifecycleState::Ready;
            candidate.watermark = watermark;
            candidate.artifact = Some(artifact.clone());
        })
    }

    /// Borrowed pre-WAL validation of the actual target and frozen revision.
    /// Retains the original allocation admission without preparing another copy.
    pub fn validate_prepared(&self, prepared: &PreparedRetentionCatalogMutation) -> Result<()> {
        if !Arc::ptr_eq(&self.identity, &prepared.identity) {
            return Err(stale());
        }
        let state = self.read()?;
        if state.summary.revision != prepared.revision || self.limits != prepared.limits {
            return Err(stale());
        }
        if let Some(old) = state.entries.get(&prepared.candidate.descriptor.generation) {
            artifact_snapshot::validate_replacement(old, &prepared.candidate.record)?;
        }
        Ok(())
    }

    pub fn apply_prepared(&self, mut prepared: PreparedRetentionCatalogMutation) -> Result<()> {
        if !Arc::ptr_eq(&self.identity, &prepared.identity) {
            return Err(stale());
        }
        let mut state = self.write()?;
        if state.summary.revision != prepared.revision || self.limits != prepared.limits {
            return Err(stale());
        }
        let generation = prepared.candidate.descriptor.generation;
        if let Some(old) = state.entries.get_mut(&generation) {
            artifact_snapshot::validate_replacement(old, &prepared.candidate.record)?;
            if old.artifact == prepared.candidate.artifact {
                prepared.candidate.artifact_pin = old.artifact_pin.take();
            }
        }
        // All validation, budget admission, record cloning and summary arithmetic
        // happened before the durable boundary. Move the existing charged owner.
        state.entries.insert(generation, prepared.candidate);
        state.summary = prepared.summary;
        Ok(())
    }

    fn prepare_clone(
        &self,
        state: &State,
        source: &RetentionGenerationRecord,
        kind: Kind,
        summary: RetentionCatalogSummary,
        charge: usize,
        edit: impl FnOnce(&mut RetentionGenerationRecord),
    ) -> Result<PreparedRetentionCatalogMutation> {
        self.limits.check_summary(summary)?;
        let reservation = self.memory.reserve(charge)?;
        let mut record = source.clone();
        edit(&mut record);
        validate_record(&record)?;
        if memory::record_bytes(&record)? > reservation.bytes() {
            return Err(StableError::new(
                "RETENTION_CATALOG_MEMORY_SIZE",
                "clone exceeded pinned allocation envelope",
            ));
        }
        Ok(PreparedRetentionCatalogMutation {
            identity: self.identity.clone(),
            revision: state.summary.revision,
            limits: self.limits,
            kind,
            candidate: StoredRecord {
                record,
                artifact_pin: None,
                _memory: reservation,
            },
            summary,
        })
    }

    fn validate_insertion(state: &State, generation: Generation) -> Result<()> {
        if state.entries.contains_key(&generation) {
            return Err(StableError::new(
                "RETENTION_GENERATION_EXISTS",
                "retention generation already exists",
            ));
        }
        if state
            .entries
            .last_key_value()
            .is_some_and(|(latest, _)| *latest >= generation)
        {
            return Err(StableError::new(
                "RETENTION_GENERATION_REGRESSION",
                "retention generation must increase monotonically",
            ));
        }
        Ok(())
    }
}

fn ready_summary(summary: RetentionCatalogSummary, bytes: u64) -> Result<RetentionCatalogSummary> {
    summary
        .next_revision()?
        .transitioned(
            RetentionLifecycleState::Building,
            RetentionLifecycleState::Ready,
        )?
        .add_artifact(bytes)
}

fn stale() -> StableError {
    StableError::new(
        "RETENTION_CATALOG_PREPARED_STALE",
        "prepared retention catalog identity, revision or policy differs",
    )
}
