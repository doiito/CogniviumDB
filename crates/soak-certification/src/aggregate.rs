use cognivium_common::Result;

use crate::error::{corrupt, limit};
use crate::{CertificationTier, Coverage, OperationCounts, SoakPlan, VerifiedEvent, WorkloadPlan};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CertificationDecision {
    SmokeOnly,
    Incomplete,
    Eligible,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SoakAggregate {
    pub event_count: u64,
    pub active_ns: u64,
    pub maximum_gap_ns: u64,
    pub operations: OperationCounts,
    pub coverage: Coverage,
    pub peak_rss_bytes: u64,
    pub peak_database_bytes: u64,
    pub peak_control_bytes: u64,
    pub peak_maintenance_debt_bytes: u64,
    pub final_database_head: u64,
    pub final_event_digest: [u8; 32],
    pub decision: CertificationDecision,
}

impl SoakAggregate {
    pub fn from_events(
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        events: &[VerifiedEvent],
    ) -> Result<Self> {
        workload.validate_for_plan(plan)?;
        let mut builder = AggregateBuilder::new(plan);
        for event in events {
            event.event().validate_for_workload(plan, workload)?;
            builder.push(event)?;
        }
        builder.finish()
    }
}

pub(crate) struct AggregateBuilder<'a> {
    plan: &'a SoakPlan,
    event_count: u64,
    previous_digest: [u8; 32],
    previous_head: Option<u64>,
    active_ns: u64,
    maximum_gap_ns: u64,
    counts: [u64; 12],
    coverage: u64,
    peak_rss: u64,
    peak_database: u64,
    peak_control: u64,
    peak_debt: u64,
}

impl<'a> AggregateBuilder<'a> {
    pub(crate) const fn new(plan: &'a SoakPlan) -> Self {
        Self {
            plan,
            event_count: 0,
            previous_digest: [0; 32],
            previous_head: None,
            active_ns: 0,
            maximum_gap_ns: 0,
            counts: [0; 12],
            coverage: 0,
            peak_rss: 0,
            peak_database: 0,
            peak_control: 0,
            peak_debt: 0,
        }
    }

    pub(crate) fn push(&mut self, verified: &VerifiedEvent) -> Result<()> {
        let event = verified.event();
        event.validate(self.plan)?;
        if event.sequence != self.event_count || event.previous_event_digest != self.previous_digest
        {
            return Err(corrupt("soak event chain is not contiguous"));
        }
        if let Some(head) = self.previous_head
            && event.database_head_before != head
        {
            return Err(corrupt("soak database head chain is not contiguous"));
        }
        self.previous_digest = verified.digest();
        self.previous_head = Some(event.database_head_after);
        self.active_ns = self
            .active_ns
            .checked_add(event.active_ns)
            .ok_or_else(|| limit("soak active duration overflows"))?;
        self.maximum_gap_ns = self.maximum_gap_ns.max(event.preceding_gap_ns);
        for (total, value) in self.counts.iter_mut().zip(event.operations.as_array()) {
            *total = total
                .checked_add(value)
                .ok_or_else(|| limit("soak operation count overflows"))?;
        }
        self.coverage |= event.coverage.0;
        self.peak_rss = self.peak_rss.max(event.resources.peak_rss_bytes);
        self.peak_database = self.peak_database.max(event.resources.database_bytes);
        self.peak_control = self.peak_control.max(event.resources.control_bytes);
        self.peak_debt = self.peak_debt.max(event.resources.maintenance_debt_bytes);
        self.event_count = self
            .event_count
            .checked_add(1)
            .ok_or_else(|| limit("soak event count overflows"))?;
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<SoakAggregate> {
        let operations = OperationCounts::from_array(self.counts);
        let coverage = Coverage(self.coverage);
        let coverage_met = operations
            .as_array()
            .into_iter()
            .zip(self.plan.coverage.as_array())
            .all(|(actual, minimum)| actual >= minimum);
        let complete = self.event_count >= self.plan.min_windows
            && self.active_ns >= self.plan.tier.required_active_ns()
            && coverage_met
            && self.maximum_gap_ns <= self.plan.max_window_gap_ns;
        let decision = if self.plan.tier == CertificationTier::Smoke {
            CertificationDecision::SmokeOnly
        } else if complete {
            CertificationDecision::Eligible
        } else {
            CertificationDecision::Incomplete
        };
        Ok(SoakAggregate {
            event_count: self.event_count,
            active_ns: self.active_ns,
            maximum_gap_ns: self.maximum_gap_ns,
            operations,
            coverage,
            peak_rss_bytes: self.peak_rss,
            peak_database_bytes: self.peak_database,
            peak_control_bytes: self.peak_control,
            peak_maintenance_debt_bytes: self.peak_debt,
            final_database_head: self.previous_head.unwrap_or(0),
            final_event_digest: self.previous_digest,
            decision,
        })
    }
}
