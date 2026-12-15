//! Fixed, original-account responsibility for an exact lifecycle transition.
use super::*;
use cognivium_common::MemoryReservation;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Activate,
    Rollback,
}

#[derive(Debug)]
struct Plan {
    activation: RetentionActivation,
    kind: Kind,
    summary: RetentionCatalogSummary,
}

/// An allocation- and revision-bound pre-WAL admission, never wire authority.
/// Consuming it changes only fixed fields in existing records, preserving pins.
///
/// ```compile_fail
/// fn cloneable<T: Clone>() {}
/// cloneable::<cognivium_retention_catalog::PreparedRetentionCatalogSwitch>();
/// ```
/// ```compile_fail
/// fn serializable<T: serde::Serialize>() {}
/// serializable::<cognivium_retention_catalog::PreparedRetentionCatalogSwitch>();
/// ```
/// ```compile_fail
/// fn deserializable<T: serde::de::DeserializeOwned>() {}
/// deserializable::<cognivium_retention_catalog::PreparedRetentionCatalogSwitch>();
/// ```
#[derive(Debug)]
#[must_use = "consume the exact Catalog transition, or drop to refund its admission"]
pub struct PreparedRetentionCatalogSwitch {
    identity: Arc<Retained<()>>,
    revision: u64,
    limits: RetentionCatalogLimits,
    plan: Plan,
    _memory: MemoryReservation,
}

impl PreparedRetentionCatalogSwitch {
    pub fn matches_activate(&self, activation: &RetentionActivation) -> bool {
        self.plan.kind == Kind::Activate && self.plan.activation == *activation
    }

    pub fn matches_rollback(&self, activation: &RetentionActivation) -> bool {
        self.plan.kind == Kind::Rollback && self.plan.activation == *activation
    }
}

impl RetentionCatalog {
    pub fn prepare_activate(
        &self,
        activation: &RetentionActivation,
    ) -> Result<PreparedRetentionCatalogSwitch> {
        self.prepare_switch(activation, Kind::Activate)
    }

    pub fn prepare_rollback(
        &self,
        activation: &RetentionActivation,
    ) -> Result<PreparedRetentionCatalogSwitch> {
        self.prepare_switch(activation, Kind::Rollback)
    }

    fn prepare_switch(
        &self,
        activation: &RetentionActivation,
        kind: Kind,
    ) -> Result<PreparedRetentionCatalogSwitch> {
        let state = self.read()?;
        let plan = validate(&state, activation, kind)?;
        let memory = self
            .memory
            .reserve(std::mem::size_of::<PreparedRetentionCatalogSwitch>())?;
        Ok(PreparedRetentionCatalogSwitch {
            identity: self.identity.clone(),
            revision: state.summary.revision,
            limits: self.limits,
            plan,
            _memory: memory,
        })
    }

    /// Does not acquire another reservation or clone either generation.
    pub fn validate_prepared_switch(
        &self,
        prepared: &PreparedRetentionCatalogSwitch,
    ) -> Result<()> {
        let state = self.read()?;
        self.validate_switch_owner(&state, prepared)
    }

    /// No new allocation or fallible step follows the first lifecycle mutation.
    pub fn apply_prepared_switch(
        &self,
        prepared: PreparedRetentionCatalogSwitch,
    ) -> Result<RetentionActivation> {
        let mut state = self.write()?;
        self.validate_switch_owner(&state, &prepared)?;
        apply(&mut state, &prepared.plan);
        Ok(prepared.plan.activation)
    }

    fn validate_switch_owner(
        &self,
        state: &State,
        prepared: &PreparedRetentionCatalogSwitch,
    ) -> Result<()> {
        if !Arc::ptr_eq(&self.identity, &prepared.identity)
            || self.limits != prepared.limits
            || state.summary.revision != prepared.revision
        {
            return Err(stale());
        }
        let actual = validate(state, &prepared.plan.activation, prepared.plan.kind)?;
        if actual.summary != prepared.plan.summary {
            return Err(stale());
        }
        Ok(())
    }

    pub fn activate(
        &self,
        generation: Generation,
        expected_active: Option<Generation>,
        commit_seq: CommitSeq,
        verified_through: CommitSeq,
    ) -> Result<RetentionActivation> {
        self.switch_direct(
            RetentionActivation {
                previous: expected_active,
                current: generation,
                commit_seq,
                verified_through,
            },
            Kind::Activate,
        )
    }

    pub fn rollback(
        &self,
        target_generation: Generation,
        expected_active: Generation,
        commit_seq: CommitSeq,
        verified_through: CommitSeq,
    ) -> Result<RetentionActivation> {
        self.switch_direct(
            RetentionActivation {
                previous: Some(expected_active),
                current: target_generation,
                commit_seq,
                verified_through,
            },
            Kind::Rollback,
        )
    }

    fn switch_direct(
        &self,
        activation: RetentionActivation,
        kind: Kind,
    ) -> Result<RetentionActivation> {
        // Replay retains the original allocation-free transition. Live callers
        // can own a prepaid ticket before WAL without duplicating this kernel.
        validate_certification(activation.commit_seq, activation.verified_through)?;
        let mut state = self.write()?;
        let plan = validate(&state, &activation, kind)?;
        apply(&mut state, &plan);
        Ok(activation)
    }
}

fn validate(state: &State, activation: &RetentionActivation, kind: Kind) -> Result<Plan> {
    validate_certification(activation.commit_seq, activation.verified_through)?;
    if state.active != activation.previous {
        return Err(conflict());
    }
    let target = state.entries.get(&activation.current).ok_or_else(missing)?;
    let expected = match kind {
        Kind::Activate => {
            if target.state != RetentionLifecycleState::Ready
                || target.watermark.delta_seq > activation.verified_through
            {
                return Err(transition(
                    "retention generation is not ready through activation commit",
                ));
            }
            validate_ready(target)?;
            RetentionLifecycleState::Ready
        }
        Kind::Rollback => {
            if activation.previous.is_none()
                || target.state != RetentionLifecycleState::Retired
                || target.watermark.delta_seq > activation.verified_through
                || target.artifact.is_none()
            {
                return Err(transition(
                    "retired retention generation is not rollback-safe",
                ));
            }
            RetentionLifecycleState::Retired
        }
    };
    if activation.previous.is_some_and(|previous| {
        previous == activation.current
            || state
                .entries
                .get(&previous)
                .is_none_or(|record| record.state != RetentionLifecycleState::Active)
    }) {
        return Err(transition(match kind {
            Kind::Activate => "previous retention generation is not active",
            Kind::Rollback => "expected retention generation is not active",
        }));
    }
    let mut summary = state
        .summary
        .next_revision()?
        .transitioned(expected, RetentionLifecycleState::Active)?;
    if activation.previous.is_some() {
        summary = summary.transitioned(
            RetentionLifecycleState::Active,
            RetentionLifecycleState::Retired,
        )?;
    }
    Ok(Plan {
        activation: activation.clone(),
        kind,
        summary,
    })
}

fn apply(state: &mut State, plan: &Plan) {
    let activation = &plan.activation;
    let target = state
        .entries
        .get_mut(&activation.current)
        .expect("validated target under the same Catalog guard");
    target.watermark.delta_seq = activation.verified_through;
    target.state = RetentionLifecycleState::Active;
    target.activated_at = Some(activation.commit_seq);
    target.retired_at = None;
    target.reclaimed_at = None;
    if let Some(previous) = activation.previous {
        let previous = state
            .entries
            .get_mut(&previous)
            .expect("validated distinct Active under the same Catalog guard");
        previous.state = RetentionLifecycleState::Retired;
        previous.retired_at = Some(activation.commit_seq);
    }
    state.active = Some(activation.current);
    state.summary = plan.summary;
}

fn stale() -> StableError {
    StableError::new(
        "RETENTION_CATALOG_PREPARED_STALE",
        "prepared retention switch identity, revision or policy differs",
    )
}
