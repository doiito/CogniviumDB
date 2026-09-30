use cognivium_common::Result;

use crate::aggregate::AggregateBuilder;
use crate::error::{corrupt, limit};
use crate::{SoakAggregate, SoakPlan, VerifiedDiagnostic, VerifiedEvent, WorkloadPlan};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FullRescanPoint {
    pub(crate) event_count: u64,
    pub(crate) diagnostic_count: u64,
    pub(crate) active_ns: u64,
    pub(crate) final_event_digest: [u8; 32],
    pub(crate) final_diagnostic_digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AuthorityProgress {
    pub(crate) aggregate: SoakAggregate,
    pub(crate) last_database_identity_digest: Option<[u8; 32]>,
    pub(crate) last_finished_unix_ms: Option<u64>,
    pub(crate) diagnostic_count: u64,
    pub(crate) current_failed_attempts: u32,
    pub(crate) last_diagnostic_digest: [u8; 32],
    pub(crate) last_diagnostic_identity: Option<(u64, u32)>,
    pub(crate) full_rescan: FullRescanPoint,
}

impl AuthorityProgress {
    pub(crate) fn genesis(plan: &SoakPlan) -> Result<Self> {
        Ok(Self {
            aggregate: AggregateBuilder::new().finish(plan)?,
            last_database_identity_digest: None,
            last_finished_unix_ms: None,
            diagnostic_count: 0,
            current_failed_attempts: 0,
            last_diagnostic_digest: [0; 32],
            last_diagnostic_identity: None,
            full_rescan: FullRescanPoint {
                event_count: 0,
                diagnostic_count: 0,
                active_ns: 0,
                final_event_digest: [0; 32],
                final_diagnostic_digest: [0; 32],
            },
        })
    }

    pub(crate) fn validate(&self, plan: &SoakPlan) -> Result<()> {
        AggregateBuilder::resume(plan, &self.aggregate)?;
        let has_events = self.aggregate.event_count != 0;
        if has_events
            != (self.last_database_identity_digest.is_some()
                && self.last_finished_unix_ms.is_some())
        {
            return Err(corrupt(
                "soak authority progress event tail is noncanonical",
            ));
        }
        if (self.diagnostic_count == 0)
            != (self.last_diagnostic_digest == [0; 32] && self.last_diagnostic_identity.is_none())
        {
            return Err(corrupt(
                "soak authority progress diagnostic tail is noncanonical",
            ));
        }
        if self.current_failed_attempts > plan.limits.max_attempts_per_event
            || u64::from(self.current_failed_attempts) > self.diagnostic_count
        {
            return Err(corrupt(
                "soak authority progress failed-attempt count is invalid",
            ));
        }
        if self.current_failed_attempts == 0 {
            if self.last_diagnostic_identity.is_some_and(|(sequence, _)| {
                sequence >= self.aggregate.event_count && self.aggregate.event_count != 0
            }) || (self.aggregate.event_count == 0 && self.last_diagnostic_identity.is_some())
            {
                return Err(corrupt(
                    "soak authority progress diagnostic identity is ahead",
                ));
            }
        } else if self.last_diagnostic_identity
            != Some((self.aggregate.event_count, self.current_failed_attempts))
        {
            return Err(corrupt(
                "soak authority progress current diagnostic identity differs",
            ));
        }
        if self.authority_records()? > plan.limits.max_authority_records()?
            || self.full_rescan.event_count > self.aggregate.event_count
            || self.full_rescan.diagnostic_count > self.diagnostic_count
            || self.full_rescan.active_ns > self.aggregate.active_ns
            || (self.full_rescan.event_count == self.aggregate.event_count
                && self.full_rescan.final_event_digest != self.aggregate.final_event_digest)
            || (self.full_rescan.diagnostic_count == self.diagnostic_count
                && self.full_rescan.final_diagnostic_digest != self.last_diagnostic_digest)
        {
            return Err(corrupt("soak authority full-rescan point is invalid"));
        }
        Ok(())
    }

    pub(crate) fn authority_records(&self) -> Result<u64> {
        self.aggregate
            .event_count
            .checked_add(self.diagnostic_count)
            .ok_or_else(|| limit("soak authority progress record count overflows"))
    }

    pub(crate) fn apply_event(
        &mut self,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        verified: &VerifiedEvent,
    ) -> Result<()> {
        let event = verified.event();
        event
            .validate_for_workload(plan, workload)
            .map_err(|_| corrupt("soak event workload contract is invalid"))?;
        let expected_attempt = self
            .current_failed_attempts
            .checked_add(1)
            .ok_or_else(|| limit("soak event attempt count overflows"))?;
        if event.attempt != expected_attempt {
            return Err(corrupt(
                "soak event attempt does not follow diagnostic attempts",
            ));
        }
        if let Some(identity) = self.last_database_identity_digest
            && event.database_identity_digest != identity
        {
            return Err(corrupt("soak database identity chain changed"));
        }
        if event.preceding_gap_ns
            != expected_gap_ns(self.last_finished_unix_ms, event.started_unix_ms)?
        {
            return Err(corrupt("soak event preceding gap chain is not exact"));
        }
        let mut aggregate = AggregateBuilder::resume(plan, &self.aggregate)?;
        aggregate.push(plan, verified)?;
        self.aggregate = aggregate.finish(plan)?;
        self.last_database_identity_digest = Some(event.database_identity_digest);
        self.last_finished_unix_ms = Some(event.finished_unix_ms);
        self.current_failed_attempts = 0;
        self.validate(plan)
    }

    pub(crate) fn apply_diagnostic(
        &mut self,
        plan: &SoakPlan,
        verified: &VerifiedDiagnostic,
    ) -> Result<()> {
        let diagnostic = verified.diagnostic();
        diagnostic
            .validate(plan)
            .map_err(|_| corrupt("soak diagnostic semantic contract is invalid"))?;
        let expected_attempt = self
            .current_failed_attempts
            .checked_add(1)
            .ok_or_else(|| limit("soak diagnostic attempt count overflows"))?;
        if diagnostic.sequence != self.aggregate.event_count
            || diagnostic.attempt != expected_attempt
            || diagnostic.previous_diagnostic_digest != self.last_diagnostic_digest
        {
            return Err(corrupt("soak diagnostic chain is not contiguous"));
        }
        self.diagnostic_count = self
            .diagnostic_count
            .checked_add(1)
            .ok_or_else(|| limit("soak diagnostic scan count overflows"))?;
        let bytes = self
            .diagnostic_count
            .checked_mul(crate::diagnostic_wire::DIAGNOSTIC_BYTES as u64)
            .ok_or_else(|| limit("soak diagnostic byte count overflows"))?;
        if bytes > plan.limits.max_diagnostic_bytes {
            return Err(limit("soak diagnostic chain exceeds the plan"));
        }
        self.current_failed_attempts = expected_attempt;
        self.last_diagnostic_digest = verified.digest();
        self.last_diagnostic_identity = Some((diagnostic.sequence, diagnostic.attempt));
        self.validate(plan)
    }

    pub(crate) fn mark_full_rescan(&mut self) {
        self.full_rescan = FullRescanPoint {
            event_count: self.aggregate.event_count,
            diagnostic_count: self.diagnostic_count,
            active_ns: self.aggregate.active_ns,
            final_event_digest: self.aggregate.final_event_digest,
            final_diagnostic_digest: self.last_diagnostic_digest,
        };
    }

    pub(crate) fn full_rescan_due(&self, plan: &SoakPlan) -> Result<bool> {
        let verified_records = self
            .full_rescan
            .event_count
            .checked_add(self.full_rescan.diagnostic_count)
            .ok_or_else(|| limit("soak full-rescan record point overflows"))?;
        let records = self
            .authority_records()?
            .checked_sub(verified_records)
            .ok_or_else(|| corrupt("soak full-rescan record point is ahead"))?;
        let active = self
            .aggregate
            .active_ns
            .checked_sub(self.full_rescan.active_ns)
            .ok_or_else(|| corrupt("soak full-rescan active point is ahead"))?;
        Ok(records >= plan.authority_state.full_rescan_records
            || active >= plan.authority_state.full_rescan_active_ns)
    }
}

pub(crate) fn expected_gap_ns(
    previous_finished_unix_ms: Option<u64>,
    started_unix_ms: u64,
) -> Result<u64> {
    match previous_finished_unix_ms {
        None => Ok(0),
        Some(previous) => started_unix_ms
            .checked_sub(previous)
            .and_then(|milliseconds| milliseconds.checked_mul(1_000_000))
            .ok_or_else(|| corrupt("soak event clock regressed or gap overflowed")),
    }
}
