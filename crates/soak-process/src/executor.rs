use std::path::Path;

use cognivium_common::Result;
use cognivium_soak_certification::{
    AttemptProcessFacts, CompletedWindow, FailureStage, SoakPlan, WindowExecution, WindowExecutor,
    WindowFailure, WindowRequest, WorkloadPlan,
};

use crate::config::ProcessExecutorConfig;
use crate::process::{ExitObservation, RunFailureKind, WorkerRun, run_worker};
use crate::request_store::RequestStore;

#[cfg(test)]
mod tests;

#[derive(Debug)]
pub struct ProcessExecutor {
    config: ProcessExecutorConfig,
    requests: RequestStore,
}

impl ProcessExecutor {
    pub fn open(control_root: impl AsRef<Path>, config: ProcessExecutorConfig) -> Result<Self> {
        Ok(Self {
            requests: RequestStore::open(control_root.as_ref())?,
            config,
        })
    }
}

impl WindowExecutor for ProcessExecutor {
    fn execute(
        &mut self,
        plan: &SoakPlan,
        workload: &WorkloadPlan,
        proposed: &WindowRequest,
    ) -> Result<WindowExecution> {
        let published = match self.requests.publish_or_reuse(plan, workload, proposed) {
            Ok(published) => published,
            Err(_) => {
                return failure(
                    proposed.clone(),
                    FailureStage::RequestPublication,
                    "SOAK_REQUEST_PUBLICATION",
                    AttemptProcessFacts::not_started(proposed),
                );
            }
        };
        let request = published.request;
        match run_worker(&self.config, &published.path, &request)? {
            WorkerRun::Failed { kind, facts } => {
                let (stage, code) = match kind {
                    RunFailureKind::Clock => (FailureStage::WorkerSpawn, "SOAK_CLOCK"),
                    RunFailureKind::Spawn => (FailureStage::WorkerSpawn, "SOAK_WORKER_SPAWN"),
                    RunFailureKind::Wait => (FailureStage::WorkerWait, "SOAK_WORKER_WAIT"),
                    RunFailureKind::Timeout => (FailureStage::WorkerTimeout, "SOAK_WORKER_TIMEOUT"),
                };
                failure(request, stage, code, facts)
            }
            WorkerRun::Exited(observation) => finish(plan, workload, request, *observation),
        }
    }
}

fn finish(
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    request: WindowRequest,
    observation: ExitObservation,
) -> Result<WindowExecution> {
    let facts = observation.facts;
    if facts.exit_code() != Some(0) || facts.terminating_signal().is_some() {
        return failure(request, FailureStage::WorkerExit, "SOAK_WORKER_EXIT", facts);
    }
    if observation.drain_timed_out {
        return failure(
            request,
            FailureStage::ReceiptRead,
            "SOAK_PIPE_DRAIN_TIMEOUT",
            facts,
        );
    }
    if observation.pipe_read_failed {
        return failure(
            request,
            FailureStage::ReceiptRead,
            "SOAK_RECEIPT_READ",
            facts,
        );
    }
    if observation.stderr_limit_exceeded {
        return failure(
            request,
            FailureStage::ReceiptRead,
            "SOAK_STDERR_LIMIT",
            facts,
        );
    }
    if !observation.stdout.is_exact() {
        return failure(
            request,
            FailureStage::ReceiptRead,
            "SOAK_RECEIPT_LENGTH",
            facts,
        );
    }
    let receipt = match observation.stdout.decode(plan, workload, &request) {
        Ok(receipt) => receipt,
        Err(_) => {
            return failure(
                request,
                FailureStage::ReceiptDecode,
                "SOAK_RECEIPT_DECODE",
                facts,
            );
        }
    };
    let completed = CompletedWindow::new(receipt, facts)?;
    Ok(WindowExecution::completed(request, completed))
}

fn failure(
    request: WindowRequest,
    stage: FailureStage,
    code: &'static str,
    facts: AttemptProcessFacts,
) -> Result<WindowExecution> {
    Ok(WindowExecution::failed(
        request,
        WindowFailure::new(stage, code, facts)?,
    ))
}
