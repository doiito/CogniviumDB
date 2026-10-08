#![forbid(unsafe_code)]

mod open_record;
mod page;
mod read;
mod statistics;

pub use open_record::RetentionOpenState;
pub use page::{
    MAX_RETENTION_PAGE_EXAMINED, MAX_RETENTION_PAGE_ROWS, RETENTION_ROW_JSON_UPPER_BYTES,
    RetentionCatalogCursor, RetentionCatalogPage, RetentionCatalogPageRequest,
    RetentionGenerationMetadata,
};
pub use statistics::{RetentionCatalogSummary, RetentionLifecycleCounts};

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use cognivium_common::{Digest, Result, StableError};
use cognivium_retention_api::{
    RetentionAuthorityBinding, RetentionDescriptor, RetentionVerificationReport, RetentionWatermark,
};
use cognivium_types::{CommitSeq, Generation};
use serde::{Deserialize, Serialize};

pub const MAX_RETENTION_PROVIDER_CONFIG_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RetentionLifecycleState {
    Building,
    Ready,
    Active,
    Retired,
    Reclaimed,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetentionArtifactBinding {
    pub manifest_digest: Digest,
    pub total_bytes: u64,
    pub verification: RetentionVerificationReport,
    pub authority: RetentionAuthorityBinding,
    pub publication_digest: Digest,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetentionGenerationRecord {
    pub descriptor: RetentionDescriptor,
    pub provider_config: Vec<u8>,
    pub state: RetentionLifecycleState,
    pub target_seq: CommitSeq,
    pub watermark: RetentionWatermark,
    pub artifact: Option<RetentionArtifactBinding>,
    pub activated_at: Option<CommitSeq>,
    pub retired_at: Option<CommitSeq>,
    pub reclaimed_at: Option<CommitSeq>,
    pub failure_code: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetentionActivation {
    pub previous: Option<Generation>,
    pub current: Generation,
    pub commit_seq: CommitSeq,
    pub verified_through: CommitSeq,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetentionReclamation {
    pub generations: Vec<Generation>,
    pub commit_seq: CommitSeq,
}

#[derive(Debug, Default)]
struct State {
    entries: BTreeMap<Generation, RetentionGenerationRecord>,
    active: Option<Generation>,
    summary: RetentionCatalogSummary,
}

/// Durable lifecycle truth for the single database-wide retention projection.
/// Runtime overlay watermarks are deliberately not advanced by unrelated
/// commits; only a verified activation/rollback may certify a newer prefix.
#[derive(Debug, Default)]
pub struct RetentionCatalog {
    state: RwLock<State>,
    identity: Arc<()>,
}

impl RetentionCatalog {
    pub fn register(&self, record: RetentionGenerationRecord) -> Result<()> {
        validate_record(&record)?;
        if record.state != RetentionLifecycleState::Building {
            return Err(transition("new retention generation must start building"));
        }
        self.insert_new(record)
    }

    pub fn publish_ready(&self, record: RetentionGenerationRecord) -> Result<()> {
        validate_record(&record)?;
        if record.state != RetentionLifecycleState::Ready {
            return Err(transition("published retention generation must be ready"));
        }
        validate_ready(&record)?;
        self.insert_new(record)
    }

    pub fn mark_ready(
        &self,
        generation: Generation,
        watermark: RetentionWatermark,
        artifact: RetentionArtifactBinding,
    ) -> Result<()> {
        let mut state = self.write()?;
        let record = state.entries.get(&generation).ok_or_else(missing)?;
        if record.state != RetentionLifecycleState::Building {
            return Err(transition(
                "only a building retention generation can become ready",
            ));
        }
        let mut candidate = record.clone();
        candidate.state = RetentionLifecycleState::Ready;
        candidate.watermark = watermark;
        let artifact_bytes = artifact.total_bytes;
        candidate.artifact = Some(artifact);
        validate_record(&candidate)?;
        let summary = state
            .summary
            .next_revision()?
            .transitioned(
                RetentionLifecycleState::Building,
                RetentionLifecycleState::Ready,
            )?
            .add_artifact(artifact_bytes)?;
        *entry_mut(&mut state, generation)? = candidate;
        state.summary = summary;
        Ok(())
    }

    pub fn mark_failed(
        &self,
        generation: Generation,
        failure_code: impl Into<String>,
    ) -> Result<()> {
        let failure_code = failure_code.into();
        validate_failure_code(&failure_code)?;
        let mut state = self.write()?;
        let record = state.entries.get(&generation).ok_or_else(missing)?;
        if !matches!(
            record.state,
            RetentionLifecycleState::Building | RetentionLifecycleState::Ready
        ) {
            return Err(transition(
                "only building or ready retention generations can fail",
            ));
        }
        let summary = state
            .summary
            .next_revision()?
            .transitioned(record.state, RetentionLifecycleState::Failed)?;
        let record = entry_mut(&mut state, generation)?;
        record.state = RetentionLifecycleState::Failed;
        record.failure_code = Some(failure_code);
        state.summary = summary;
        Ok(())
    }

    pub fn activate(
        &self,
        generation: Generation,
        expected_active: Option<Generation>,
        commit_seq: CommitSeq,
        verified_through: CommitSeq,
    ) -> Result<RetentionActivation> {
        validate_certification(commit_seq, verified_through)?;
        let mut state = self.write()?;
        if state.active != expected_active {
            return Err(conflict());
        }
        let target = state.entries.get(&generation).ok_or_else(missing)?;
        if target.state != RetentionLifecycleState::Ready
            || target.watermark.delta_seq > verified_through
        {
            return Err(transition(
                "retention generation is not ready through activation commit",
            ));
        }
        validate_ready(target)?;
        if expected_active.is_some_and(|previous| {
            previous == generation
                || state
                    .entries
                    .get(&previous)
                    .is_none_or(|record| record.state != RetentionLifecycleState::Active)
        }) {
            return Err(transition("previous retention generation is not active"));
        }
        let mut summary = state.summary.next_revision()?.transitioned(
            RetentionLifecycleState::Ready,
            RetentionLifecycleState::Active,
        )?;
        if expected_active.is_some() {
            summary = summary.transitioned(
                RetentionLifecycleState::Active,
                RetentionLifecycleState::Retired,
            )?;
        }
        let target = entry_mut(&mut state, generation)?;
        target.watermark.delta_seq = verified_through;
        target.state = RetentionLifecycleState::Active;
        target.activated_at = Some(commit_seq);
        target.retired_at = None;
        target.reclaimed_at = None;
        if let Some(previous) = expected_active {
            let previous = entry_mut(&mut state, previous)?;
            previous.state = RetentionLifecycleState::Retired;
            previous.retired_at = Some(commit_seq);
        }
        state.active = Some(generation);
        state.summary = summary;
        Ok(RetentionActivation {
            previous: expected_active,
            current: generation,
            commit_seq,
            verified_through,
        })
    }

    pub fn rollback(
        &self,
        target_generation: Generation,
        expected_active: Generation,
        commit_seq: CommitSeq,
        verified_through: CommitSeq,
    ) -> Result<RetentionActivation> {
        validate_certification(commit_seq, verified_through)?;
        let mut state = self.write()?;
        if state.active != Some(expected_active) {
            return Err(conflict());
        }
        let target = state.entries.get(&target_generation).ok_or_else(missing)?;
        if target.state != RetentionLifecycleState::Retired
            || target.watermark.delta_seq > verified_through
            || target.artifact.is_none()
        {
            return Err(transition(
                "retired retention generation is not rollback-safe",
            ));
        }
        if target_generation == expected_active
            || state
                .entries
                .get(&expected_active)
                .is_none_or(|record| record.state != RetentionLifecycleState::Active)
        {
            return Err(transition("expected retention generation is not active"));
        }
        let summary = state
            .summary
            .next_revision()?
            .transitioned(
                RetentionLifecycleState::Retired,
                RetentionLifecycleState::Active,
            )?
            .transitioned(
                RetentionLifecycleState::Active,
                RetentionLifecycleState::Retired,
            )?;
        let target = entry_mut(&mut state, target_generation)?;
        target.watermark.delta_seq = verified_through;
        target.state = RetentionLifecycleState::Active;
        target.activated_at = Some(commit_seq);
        target.retired_at = None;
        target.reclaimed_at = None;
        let previous = entry_mut(&mut state, expected_active)?;
        previous.state = RetentionLifecycleState::Retired;
        previous.retired_at = Some(commit_seq);
        state.active = Some(target_generation);
        state.summary = summary;
        Ok(RetentionActivation {
            previous: Some(expected_active),
            current: target_generation,
            commit_seq,
            verified_through,
        })
    }

    pub fn reclaim(
        &self,
        generations: &[Generation],
        commit_seq: CommitSeq,
    ) -> Result<RetentionReclamation> {
        if commit_seq.0 == 0 || generations.is_empty() {
            return Err(transition("retention reclamation is empty or unsequenced"));
        }
        let mut ordered = generations.to_vec();
        ordered.sort();
        ordered.dedup();
        if ordered.len() != generations.len() {
            return Err(transition(
                "retention reclamation generations must be unique",
            ));
        }
        let mut state = self.write()?;
        let mut summary = state.summary.next_revision()?;
        for generation in &ordered {
            let record = state.entries.get(generation).ok_or_else(missing)?;
            if state.active == Some(*generation)
                || record.state != RetentionLifecycleState::Retired
                || record
                    .retired_at
                    .is_none_or(|retired| retired >= commit_seq)
            {
                return Err(transition(
                    "only an older retired retention generation can be reclaimed",
                ));
            }
            summary = summary.transitioned(
                RetentionLifecycleState::Retired,
                RetentionLifecycleState::Reclaimed,
            )?;
            if let Some(artifact) = &record.artifact {
                summary = summary.remove_artifact(artifact.total_bytes)?;
            }
        }
        for generation in &ordered {
            let record = entry_mut(&mut state, *generation)?;
            record.state = RetentionLifecycleState::Reclaimed;
            record.reclaimed_at = Some(commit_seq);
        }
        state.summary = summary;
        Ok(RetentionReclamation {
            generations: ordered,
            commit_seq,
        })
    }

    pub fn active(&self) -> Result<Option<RetentionGenerationRecord>> {
        let state = self.read()?;
        Ok(state
            .active
            .and_then(|generation| state.entries.get(&generation).cloned()))
    }

    pub fn get(&self, generation: Generation) -> Result<Option<RetentionGenerationRecord>> {
        Ok(self.read()?.entries.get(&generation).cloned())
    }

    pub fn records(&self) -> Result<Vec<RetentionGenerationRecord>> {
        Ok(self.read()?.entries.values().cloned().collect())
    }

    fn insert_new(&self, record: RetentionGenerationRecord) -> Result<()> {
        let generation = record.descriptor.generation;
        let mut state = self.write()?;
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
        let summary = state.summary.inserted(&record)?;
        state.entries.insert(generation, record);
        state.summary = summary;
        Ok(())
    }

    fn read(&self) -> Result<std::sync::RwLockReadGuard<'_, State>> {
        self.state.read().map_err(|_| poisoned())
    }

    fn try_read(&self) -> Result<std::sync::RwLockReadGuard<'_, State>> {
        self.state.try_read().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => StableError {
                code: "RETENTION_CATALOG_BUSY".into(),
                message: "retention catalog is busy; retry within the original deadline".into(),
                retryable: true,
            },
            std::sync::TryLockError::Poisoned(_) => poisoned(),
        })
    }

    fn write(&self) -> Result<std::sync::RwLockWriteGuard<'_, State>> {
        self.state.write().map_err(|_| poisoned())
    }
}

fn validate_record(record: &RetentionGenerationRecord) -> Result<()> {
    if record.descriptor.generation.0 == 0
        || record.descriptor.format.major == 0
        || record.target_seq.0 == 0
        || record.provider_config.len() > MAX_RETENTION_PROVIDER_CONFIG_BYTES
        || Digest::blake3(&record.provider_config) != record.descriptor.config_digest
        || record.watermark.base_seq > record.watermark.delta_seq
    {
        return Err(invalid(
            "retention generation identity or bounds are invalid",
        ));
    }
    match record.state {
        RetentionLifecycleState::Building => {
            if record.artifact.is_some()
                || record.watermark.base_seq.0 != 0
                || record.watermark.delta_seq.0 != 0
                || record.activated_at.is_some()
                || record.retired_at.is_some()
                || record.reclaimed_at.is_some()
                || record.failure_code.is_some()
            {
                return Err(invalid("building retention generation is not clean"));
            }
        }
        RetentionLifecycleState::Ready => {
            validate_ready(record)?;
        }
        RetentionLifecycleState::Failed => {
            if record
                .failure_code
                .as_deref()
                .is_none_or(|code| code.is_empty())
                || record.activated_at.is_some()
                || record.retired_at.is_some()
                || record.reclaimed_at.is_some()
            {
                return Err(invalid("failed retention generation is invalid"));
            }
        }
        RetentionLifecycleState::Active
        | RetentionLifecycleState::Retired
        | RetentionLifecycleState::Reclaimed => {
            if record.artifact.is_none() || record.failure_code.is_some() {
                return Err(invalid("live retention generation lacks its artifact"));
            }
        }
    }
    Ok(())
}

fn validate_ready(record: &RetentionGenerationRecord) -> Result<()> {
    validate_bound_artifact(record)?;
    if record.activated_at.is_some()
        || record.retired_at.is_some()
        || record.reclaimed_at.is_some()
        || record.failure_code.is_some()
    {
        return Err(invalid(
            "ready retention generation is not a fully bound artifact",
        ));
    }
    Ok(())
}

fn validate_bound_artifact(record: &RetentionGenerationRecord) -> Result<()> {
    let artifact = record
        .artifact
        .as_ref()
        .ok_or_else(|| invalid("ready retention generation has no artifact"))?;
    artifact.authority.validate()?;
    if !record.descriptor.capabilities.production_ready()
        || record.watermark.base_seq != record.target_seq
        || record.watermark.base_seq.0 != artifact.authority.head
        || record.watermark.delta_seq < record.target_seq
        || artifact.total_bytes == 0
        || !artifact.verification.is_publishable()
        || !valid_digest(&artifact.manifest_digest)
        || !valid_digest(&artifact.publication_digest)
    {
        return Err(invalid(
            "ready retention generation is not a fully bound artifact",
        ));
    }
    Ok(())
}

fn validate_certification(commit_seq: CommitSeq, verified_through: CommitSeq) -> Result<()> {
    if commit_seq.0 == 0 || verified_through != commit_seq {
        return Err(transition(
            "retention activation must be verified through its own commit",
        ));
    }
    Ok(())
}

fn validate_failure_code(code: &str) -> Result<()> {
    if code.is_empty() || code.len() > 128 || !code.bytes().all(|byte| byte.is_ascii_graphic()) {
        Err(invalid("retention failure code is invalid"))
    } else {
        Ok(())
    }
}

fn valid_digest(digest: &Digest) -> bool {
    digest.algorithm == "blake3"
        && digest.value.len() == 64
        && digest
            .value
            .bytes()
            .all(|value| value.is_ascii_digit() || (b'a'..=b'f').contains(&value))
}

fn entry_mut(state: &mut State, generation: Generation) -> Result<&mut RetentionGenerationRecord> {
    state.entries.get_mut(&generation).ok_or_else(missing)
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_RETENTION_GENERATION", message)
}

fn transition(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_RETENTION_TRANSITION", message)
}

fn conflict() -> StableError {
    StableError::new(
        "ACTIVE_RETENTION_GENERATION_CONFLICT",
        "active retention generation changed while transition was prepared",
    )
}

fn missing() -> StableError {
    StableError::new(
        "RETENTION_GENERATION_NOT_FOUND",
        "retention generation is missing",
    )
}

fn poisoned() -> StableError {
    StableError::new(
        "RETENTION_CATALOG_POISONED",
        "retention catalog lock poisoned",
    )
}

#[cfg(test)]
mod tests;
