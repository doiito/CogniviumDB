use cognivium_soak_certification::{AnalyticsMaintenance, WorkloadPlan};

use super::{MutationKind, PlannedMutation, TenantScope, WindowProgram};
use crate::error::{AppError, Result};
use crate::index_registry;

const MAXIMUM_LIFECYCLES: usize = 3;
const COMMITS_PER_LIFECYCLE: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LifecyclePurpose {
    Rotation,
    GraphSourceBootstrap,
    PeriodicGraphAnalytics,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PlannedIndexLifecycle {
    purpose: LifecyclePurpose,
    slot: u8,
    offset: u8,
}

impl PlannedIndexLifecycle {
    pub(crate) const fn purpose(self) -> LifecyclePurpose {
        self.purpose
    }

    pub(crate) const fn slot(self) -> u8 {
        self.slot
    }

    pub(super) const fn kinds(self) -> [MutationKind; COMMITS_PER_LIFECYCLE] {
        match self.purpose {
            LifecyclePurpose::Rotation => [
                MutationKind::IndexBuild,
                MutationKind::IndexActivate,
                MutationKind::IndexReclaim,
            ],
            LifecyclePurpose::GraphSourceBootstrap => [
                MutationKind::GraphSourceBuild,
                MutationKind::GraphSourceActivate,
                MutationKind::GraphSourceReclaim,
            ],
            LifecyclePurpose::PeriodicGraphAnalytics => [
                MutationKind::GraphAnalyticsBuild,
                MutationKind::GraphAnalyticsActivate,
                MutationKind::GraphAnalyticsReclaim,
            ],
        }
    }

    /// Direct access to the bounded maintenance suffix, never a full mutation scan.
    pub(crate) fn mutations(
        self,
        program: &WindowProgram,
    ) -> Result<[&PlannedMutation; COMMITS_PER_LIFECYCLE]> {
        let plan = program.maintenance_plan()?;
        if !plan.actions().any(|action| *action == self) {
            return Err(AppError::corrupt(
                "lifecycle does not belong to this window plan",
            ));
        }
        let suffix_len = usize::from(plan.len) * COMMITS_PER_LIFECYCLE;
        let start = program
            .mutations
            .len()
            .checked_sub(suffix_len)
            .and_then(|start| start.checked_add(usize::from(self.offset)))
            .ok_or_else(|| AppError::corrupt("lifecycle mutation offset is invalid"))?;
        let end = start
            .checked_add(COMMITS_PER_LIFECYCLE)
            .ok_or_else(|| AppError::limit("lifecycle mutation range overflows"))?;
        let mutations = program
            .mutations
            .get(start..end)
            .ok_or_else(|| AppError::corrupt("lifecycle mutation suffix is incomplete"))?;
        for (index, (mutation, kind)) in mutations.iter().zip(self.kinds()).enumerate() {
            let expected = program
                .database_head_before
                .checked_add(
                    u64::try_from(start + index)
                        .map_err(|_| AppError::limit("mutation position exceeds u64"))?,
                )
                .and_then(|value| value.checked_add(1))
                .ok_or_else(|| AppError::limit("lifecycle planned commit overflows"))?;
            if mutation.kind != kind
                || mutation.source_sequence != program.execution_sequence
                || mutation.ordinal != 0
                || mutation.tenant != TenantScope::System
                || mutation.expected_commit_seq != expected
            {
                return Err(AppError::corrupt(
                    "lifecycle mutation differs from its ordered window plan",
                ));
            }
        }
        Ok([&mutations[0], &mutations[1], &mutations[2]])
    }

    pub(crate) const fn oracle_domains(self) -> [&'static [u8]; 4] {
        match self.purpose {
            LifecyclePurpose::Rotation => [
                b"index-build",
                b"index-activate",
                b"index-reclaim",
                b"index-reclaimed-generations",
            ],
            LifecyclePurpose::GraphSourceBootstrap => [
                b"graph-source-build",
                b"graph-source-activate",
                b"graph-source-reclaim",
                b"graph-source-reclaimed-generations",
            ],
            LifecyclePurpose::PeriodicGraphAnalytics => [
                b"graph-analytics-build",
                b"graph-analytics-activate",
                b"graph-analytics-reclaim",
                b"graph-analytics-reclaimed-generations",
            ],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WindowMaintenance {
    actions: [Option<PlannedIndexLifecycle>; MAXIMUM_LIFECYCLES],
    len: u8,
    analytics: AnalyticsMaintenance,
}

impl WindowMaintenance {
    pub(super) fn build(workload: &WorkloadPlan, sequence: u64) -> Result<Self> {
        let schedule = index_registry::maintenance_schedule(sequence, workload)?;
        let mut plan = Self {
            actions: [None; MAXIMUM_LIFECYCLES],
            len: 0,
            analytics: schedule.analytics(),
        };
        if let Some(slot) = schedule.ordinary_slot() {
            plan.push(LifecyclePurpose::Rotation, slot)?;
        }
        if let Some(slot) = schedule.bootstrap_slot() {
            plan.push(LifecyclePurpose::GraphSourceBootstrap, slot)?;
        }
        if let AnalyticsMaintenance::Separate { slot } = schedule.analytics() {
            plan.push(LifecyclePurpose::PeriodicGraphAnalytics, slot)?;
        }
        if plan.commit_count() != schedule.commit_count() {
            return Err(AppError::corrupt(
                "lifecycle action ledger differs from pure schedule",
            ));
        }
        Ok(plan)
    }

    fn push(&mut self, purpose: LifecyclePurpose, slot: u8) -> Result<()> {
        index_registry::spec_for_slot(slot)?;
        if self
            .actions()
            .any(|action| action.slot == slot || action.purpose == purpose)
        {
            return Err(AppError::corrupt(
                "window repeats a lifecycle slot or purpose",
            ));
        }
        let position = usize::from(self.len);
        let entry = self
            .actions
            .get_mut(position)
            .ok_or_else(|| AppError::limit("window lifecycle count exceeds its bound"))?;
        *entry = Some(PlannedIndexLifecycle {
            purpose,
            slot,
            offset: self.len * 3,
        });
        self.len += 1;
        Ok(())
    }

    pub(crate) fn actions(&self) -> impl Iterator<Item = &PlannedIndexLifecycle> {
        self.actions[..usize::from(self.len)].iter().flatten()
    }

    pub(crate) const fn analytics(&self) -> AnalyticsMaintenance {
        self.analytics
    }

    pub(crate) fn commit_count(&self) -> u64 {
        u64::from(self.len) * COMMITS_PER_LIFECYCLE as u64
    }
}
