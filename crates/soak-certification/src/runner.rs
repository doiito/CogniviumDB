use std::fmt::Debug;

use cognivium_common::Result;

use crate::diagnostic::validate_error_code;
use crate::diagnostic_wire::DIAGNOSTIC_BYTES;
use crate::error::{invalid, limit};
use crate::{
    AttemptDiagnostic, Coverage, FailureStage, SoakEvent, SoakPlan, SoakStore, VerifiedDiagnostic,
    VerifiedEvent, WindowReceipt, WindowRequest, WorkloadPlan,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StderrEvidence {
    observed_bytes: u64,
    digest: [u8; 32],
    truncated: bool,
}

impl StderrEvidence {
    pub fn new(observed_bytes: u64, digest: [u8; 32], truncated: bool) -> Result<Self> {
        let evidence = Self {
            observed_bytes,
            digest,
            truncated,
        };
        evidence.validate()?;
        Ok(evidence)
    }

    pub fn empty() -> Self {
        Self {
            observed_bytes: 0,
            digest: *blake3::hash(&[]).as_bytes(),
            truncated: false,
        }
    }

    pub const fn observed_bytes(self) -> u64 {
        self.observed_bytes
    }

    pub const fn digest(self) -> [u8; 32] {
        self.digest
    }

    pub const fn truncated(self) -> bool {
        self.truncated
    }

    fn validate(self) -> Result<()> {
        if self.observed_bytes > 1_u64 << 50
            || (self.observed_bytes == 0 && self.digest != *blake3::hash(&[]).as_bytes())
            || (self.observed_bytes != 0 && self.digest == [0; 32])
            || (self.truncated && self.observed_bytes == 0)
        {
            return Err(invalid("soak stderr evidence is noncanonical"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttemptProcessFacts {
    started_unix_ms: u64,
    finished_unix_ms: u64,
    exit_code: Option<i32>,
    terminating_signal: Option<i32>,
    timed_out: bool,
    stderr: StderrEvidence,
}

impl AttemptProcessFacts {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        started_unix_ms: u64,
        finished_unix_ms: u64,
        exit_code: Option<i32>,
        terminating_signal: Option<i32>,
        timed_out: bool,
        stderr: StderrEvidence,
    ) -> Result<Self> {
        let facts = Self {
            started_unix_ms,
            finished_unix_ms,
            exit_code,
            terminating_signal,
            timed_out,
            stderr,
        };
        facts.validate()?;
        Ok(facts)
    }

    pub const fn started_unix_ms(self) -> u64 {
        self.started_unix_ms
    }

    pub const fn finished_unix_ms(self) -> u64 {
        self.finished_unix_ms
    }

    pub const fn exit_code(self) -> Option<i32> {
        self.exit_code
    }

    pub const fn terminating_signal(self) -> Option<i32> {
        self.terminating_signal
    }

    pub const fn timed_out(self) -> bool {
        self.timed_out
    }

    pub const fn stderr(self) -> StderrEvidence {
        self.stderr
    }

    /// Produces canonical facts for a failure which happened before spawn.
    /// The caller must have validated the request first.
    pub fn not_started(request: &WindowRequest) -> Self {
        Self {
            started_unix_ms: request.issued_unix_ms,
            finished_unix_ms: request.issued_unix_ms,
            exit_code: None,
            terminating_signal: None,
            timed_out: false,
            stderr: StderrEvidence::empty(),
        }
    }

    /// Produces canonical timeout facts when the durable request has already
    /// exhausted its wall-clock window before a worker can be spawned.
    /// The caller must have validated the request first.
    pub fn deadline_elapsed(request: &WindowRequest) -> Self {
        Self {
            started_unix_ms: request.deadline_unix_ms,
            finished_unix_ms: request.deadline_unix_ms,
            exit_code: None,
            terminating_signal: None,
            timed_out: true,
            stderr: StderrEvidence::empty(),
        }
    }

    fn validate(self) -> Result<()> {
        self.stderr.validate()?;
        if self.started_unix_ms == 0
            || self.finished_unix_ms < self.started_unix_ms
            || self.exit_code.is_some_and(|value| value < 0)
            || self
                .terminating_signal
                .is_some_and(|value| !(1..=255).contains(&value))
            || (self.exit_code.is_some() && self.terminating_signal.is_some())
        {
            return Err(invalid("soak process attempt facts are noncanonical"));
        }
        Ok(())
    }

    fn validate_for_request(self, request: &WindowRequest) -> Result<()> {
        self.validate()?;
        if self.started_unix_ms < request.issued_unix_ms
            || (!self.timed_out && self.finished_unix_ms > request.deadline_unix_ms)
        {
            return Err(invalid(
                "soak process attempt is outside its request time range",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletedWindow {
    receipt: Box<WindowReceipt>,
    process: AttemptProcessFacts,
}

impl CompletedWindow {
    pub fn new(receipt: WindowReceipt, process: AttemptProcessFacts) -> Result<Self> {
        process.validate()?;
        if process.exit_code != Some(0) || process.terminating_signal.is_some() || process.timed_out
        {
            return Err(invalid(
                "a completed soak window requires a clean worker exit",
            ));
        }
        Ok(Self {
            receipt: Box::new(receipt),
            process,
        })
    }

    pub const fn receipt(&self) -> &WindowReceipt {
        &self.receipt
    }

    pub const fn process(&self) -> AttemptProcessFacts {
        self.process
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowFailure {
    stage: FailureStage,
    error_code: String,
    process: AttemptProcessFacts,
}

impl WindowFailure {
    pub fn new(
        stage: FailureStage,
        error_code: impl Into<String>,
        process: AttemptProcessFacts,
    ) -> Result<Self> {
        let failure = Self {
            stage,
            error_code: error_code.into(),
            process,
        };
        failure.validate()?;
        Ok(failure)
    }

    pub const fn stage(&self) -> FailureStage {
        self.stage
    }

    pub fn error_code(&self) -> &str {
        &self.error_code
    }

    pub const fn process(&self) -> AttemptProcessFacts {
        self.process
    }

    fn validate(&self) -> Result<()> {
        self.process.validate()?;
        validate_error_code(&self.error_code)?;
        match self.stage {
            FailureStage::RequestPublication | FailureStage::WorkerSpawn => {
                if self.process.exit_code.is_some()
                    || self.process.terminating_signal.is_some()
                    || self.process.timed_out
                {
                    return Err(invalid("pre-spawn soak failure has process exit facts"));
                }
            }
            FailureStage::WorkerWait => {
                if self.process.timed_out {
                    return Err(invalid("worker wait failure cannot be a timeout"));
                }
            }
            FailureStage::WorkerTimeout => {
                if !self.process.timed_out {
                    return Err(invalid("worker timeout lacks its timeout fact"));
                }
            }
            FailureStage::WorkerExit => {
                if self.process.timed_out
                    || (self.process.exit_code.is_none()
                        && self.process.terminating_signal.is_none())
                    || self.process.exit_code == Some(0)
                {
                    return Err(invalid("worker exit failure has invalid exit facts"));
                }
            }
            FailureStage::ReceiptRead | FailureStage::ReceiptDecode => {
                if self.process.exit_code != Some(0)
                    || self.process.terminating_signal.is_some()
                    || self.process.timed_out
                {
                    return Err(invalid("receipt failure requires a clean worker exit"));
                }
            }
            FailureStage::ReceiptValidation | FailureStage::EventPublication => {
                return Err(invalid(
                    "executor reported a supervisor-owned failure stage",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WindowOutcome {
    Completed(CompletedWindow),
    Failed(WindowFailure),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowExecution {
    request: WindowRequest,
    outcome: WindowOutcome,
}

impl WindowExecution {
    pub fn completed(request: WindowRequest, completed: CompletedWindow) -> Self {
        Self {
            request,
            outcome: WindowOutcome::Completed(completed),
        }
    }

    pub fn failed(request: WindowRequest, failure: WindowFailure) -> Self {
        Self {
            request,
            outcome: WindowOutcome::Failed(failure),
        }
    }

    pub const fn request(&self) -> &WindowRequest {
        &self.request
    }

    pub const fn outcome(&self) -> &WindowOutcome {
        &self.outcome
    }

    fn into_parts(self) -> (WindowRequest, WindowOutcome) {
        (self.request, self.outcome)
    }
}

pub trait WindowExecutor: Debug + Send {
    fn execute(
        &mut self,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        request: &WindowRequest,
    ) -> Result<WindowExecution>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunnerStep {
    EventCommitted {
        request: WindowRequest,
        event: Box<VerifiedEvent>,
    },
    AttemptFailed {
        request: WindowRequest,
        diagnostic: Box<VerifiedDiagnostic>,
    },
}

#[derive(Debug)]
pub struct SoakRunner<'a> {
    store: &'a mut SoakStore,
}

impl<'a> SoakRunner<'a> {
    pub fn new(store: &'a mut SoakStore) -> Self {
        Self { store }
    }

    pub fn run_next(
        &mut self,
        executor: &mut dyn WindowExecutor,
        issued_unix_ms: u64,
    ) -> Result<RunnerStep> {
        preflight(self.store)?;
        let plan = self.store.plan().clone();
        let workload = self.store.workload().clone();
        let sequence = self.store.next_sequence();
        let attempt = self
            .store
            .current_failed_attempts()
            .checked_add(1)
            .ok_or_else(|| limit("soak runner attempt count overflows"))?;
        let proposed_request = WindowRequest::new(
            &plan,
            &workload,
            sequence,
            attempt,
            self.store.previous_event_digest(),
            self.store.last_database_head(),
            self.store.last_database_identity_digest(),
            issued_unix_ms,
        )?;
        let execution = executor.execute(&plan, &workload, &proposed_request)?;
        execution.request().validate(&plan, &workload)?;
        validate_execution_request(&proposed_request, execution.request())?;
        let (request, outcome) = execution.into_parts();
        match outcome {
            WindowOutcome::Failed(failure) => {
                failure.validate()?;
                failure.process.validate_for_request(&request)?;
                self.commit_failure(&plan, &workload, request, failure)
            }
            WindowOutcome::Completed(completed) => {
                completed.process.validate_for_request(&request)?;
                match build_event(
                    self.store,
                    &plan,
                    &workload,
                    &request,
                    completed.receipt(),
                    completed.process(),
                ) {
                    Ok(event) => {
                        let verified = self.store.append(&event)?;
                        Ok(RunnerStep::EventCommitted {
                            request,
                            event: Box::new(verified),
                        })
                    }
                    Err(_) => self.commit_receipt_validation_failure(
                        &plan,
                        &workload,
                        request,
                        completed.process,
                    ),
                }
            }
        }
    }

    fn commit_failure(
        &mut self,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        request: WindowRequest,
        failure: WindowFailure,
    ) -> Result<RunnerStep> {
        let diagnostic = make_diagnostic(
            self.store,
            plan,
            workload,
            &request,
            failure.stage,
            failure.error_code,
            failure.process,
        )?;
        let verified = self.store.append_diagnostic(&diagnostic)?;
        Ok(RunnerStep::AttemptFailed {
            request,
            diagnostic: Box::new(verified),
        })
    }

    fn commit_receipt_validation_failure(
        &mut self,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        request: WindowRequest,
        process: AttemptProcessFacts,
    ) -> Result<RunnerStep> {
        let diagnostic = make_diagnostic(
            self.store,
            plan,
            workload,
            &request,
            FailureStage::ReceiptValidation,
            "SOAK_RECEIPT_INVALID".into(),
            process,
        )?;
        let verified = self.store.append_diagnostic(&diagnostic)?;
        Ok(RunnerStep::AttemptFailed {
            request,
            diagnostic: Box::new(verified),
        })
    }
}

fn validate_execution_request(proposed: &WindowRequest, actual: &WindowRequest) -> Result<()> {
    if !actual.has_same_execution_identity(proposed)
        || actual.issued_unix_ms > proposed.issued_unix_ms
    {
        return Err(invalid(
            "soak executor changed the stable request identity or moved time forward",
        ));
    }
    Ok(())
}

fn preflight(store: &SoakStore) -> Result<()> {
    if store.event_count() >= store.plan().limits.max_events {
        return Err(limit("soak runner reached the event limit"));
    }
    if store.current_failed_attempts() >= store.plan().limits.max_attempts_per_event {
        return Err(limit("soak runner reached the attempt limit"));
    }
    let next_diagnostic_bytes = store
        .diagnostic_count()
        .checked_add(1)
        .and_then(|count| count.checked_mul(DIAGNOSTIC_BYTES as u64))
        .ok_or_else(|| limit("soak runner diagnostic capacity overflows"))?;
    if next_diagnostic_bytes > store.plan().limits.max_diagnostic_bytes {
        return Err(limit("soak runner has no capacity for a failed attempt"));
    }
    Ok(())
}

fn build_event(
    store: &SoakStore,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    request: &WindowRequest,
    receipt: &WindowReceipt,
    process: AttemptProcessFacts,
) -> Result<SoakEvent> {
    receipt.validate(plan, workload, request)?;
    if receipt.started_unix_ms < process.started_unix_ms()
        || receipt.finished_unix_ms > process.finished_unix_ms()
    {
        return Err(invalid(
            "soak receipt time range escapes the observed worker process",
        ));
    }
    let preceding_gap_ns = match store.last_finished_unix_ms() {
        None => 0,
        Some(previous) => receipt
            .started_unix_ms
            .checked_sub(previous)
            .and_then(|milliseconds| milliseconds.checked_mul(1_000_000))
            .ok_or_else(|| invalid("soak window clock regressed or gap overflowed"))?,
    };
    let event = SoakEvent {
        run_id: plan.run_id,
        plan_digest: plan.digest()?,
        sequence: request.sequence,
        previous_event_digest: request.previous_event_digest,
        attempt: request.attempt,
        database_head_before: receipt.database_head_before,
        database_head_after: receipt.database_head_after,
        started_unix_ms: receipt.started_unix_ms,
        finished_unix_ms: receipt.finished_unix_ms,
        active_ns: receipt.active_ns,
        preceding_gap_ns,
        operations: receipt.operations,
        operation_latency: receipt.operation_latency.clone(),
        resources: receipt.resources,
        coverage: Coverage::from_counts(receipt.operations),
        request_digest: receipt.request_digest,
        oracle_digest: receipt.oracle_digest,
        metrics_digest: receipt.metrics_digest,
        database_identity_digest: receipt.database_identity_digest,
        result_distribution_digest: receipt.result_distribution_digest,
        degradation_mask: receipt.degradation_mask,
    };
    event.validate_for_workload(plan, workload)?;
    Ok(event)
}

#[allow(clippy::too_many_arguments)]
fn make_diagnostic(
    store: &SoakStore,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    request: &WindowRequest,
    stage: FailureStage,
    error_code: String,
    process: AttemptProcessFacts,
) -> Result<AttemptDiagnostic> {
    let stderr = process.stderr();
    let diagnostic = AttemptDiagnostic {
        run_id: plan.run_id,
        plan_digest: plan.digest()?,
        request_digest: request.digest(plan, workload)?,
        previous_diagnostic_digest: store.previous_diagnostic_digest(),
        sequence: request.sequence,
        attempt: request.attempt,
        stage,
        error_code,
        exit_code: process.exit_code(),
        terminating_signal: process.terminating_signal(),
        timed_out: process.timed_out(),
        started_unix_ms: process.started_unix_ms(),
        finished_unix_ms: process.finished_unix_ms(),
        stderr_observed_bytes: stderr.observed_bytes(),
        stderr_digest: stderr.digest(),
        stderr_truncated: stderr.truncated(),
    };
    diagnostic.validate(plan)?;
    Ok(diagnostic)
}
