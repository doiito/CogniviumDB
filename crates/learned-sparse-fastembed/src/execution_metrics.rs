//! Bounded per-attempt observations; never stores input, identity or error text.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use cognivium_common::Result;

#[cfg(test)]
mod tests;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct InferencePhaseSnapshot {
    pub attempts_total: u64,
    pub errors_total: u64,
    pub deadline_errors_total: u64,
    pub elapsed_micros_total: u64,
    pub elapsed_micros_max: u64,
}

/// Monotonic counters, not an atomic transaction across fields or phases.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct InferenceExecutionSnapshot {
    pub cancellation: crate::CancellationSnapshot,
    pub admission: InferencePhaseSnapshot,
    pub preparation: InferencePhaseSnapshot,
    pub forward: InferencePhaseSnapshot,
    pub postprocess: InferencePhaseSnapshot,
    /// Requests passing byte bounds; includes later tokenizer/native failures.
    pub input_records_total: u64,
    /// Active-mask tokens from successfully shape-validated tokenizer output.
    pub active_tokens_total: u64,
    pub padded_tokens_total: u64,
}

#[derive(Debug, Default)]
pub(crate) struct PhaseActivity {
    attempts: u64,
    errors: u64,
    deadline_errors: u64,
    elapsed: Duration,
    maximum: Duration,
}

impl PhaseActivity {
    pub fn observe<T>(&mut self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        let started = Instant::now();
        let result = operation();
        self.record(&result, started.elapsed());
        result
    }

    fn record<T>(&mut self, result: &Result<T>, elapsed: Duration) {
        self.attempts = self.attempts.saturating_add(1);
        if let Err(error) = result {
            self.errors = self.errors.saturating_add(1);
            if error.code == "DEADLINE_EXCEEDED" {
                self.deadline_errors = self.deadline_errors.saturating_add(1);
            }
        }
        self.elapsed = self.elapsed.saturating_add(elapsed);
        self.maximum = self.maximum.max(elapsed);
    }
}

#[derive(Debug, Default)]
pub(crate) struct ExecutionActivity {
    pub admission: PhaseActivity,
    pub preparation: PhaseActivity,
    pub forward: PhaseActivity,
    pub postprocess: PhaseActivity,
    pub input_records: u64,
    pub active_tokens: u64,
    pub padded_tokens: u64,
}

#[derive(Debug, Default)]
struct PhaseCounters {
    attempts: AtomicU64,
    errors: AtomicU64,
    deadline_errors: AtomicU64,
    elapsed_nanos: AtomicU64,
    maximum_nanos: AtomicU64,
}

impl PhaseCounters {
    fn merge(&self, activity: &PhaseActivity) {
        if activity.attempts == 0 {
            return;
        }
        add(&self.attempts, activity.attempts);
        add(&self.errors, activity.errors);
        add(&self.deadline_errors, activity.deadline_errors);
        add(&self.elapsed_nanos, nanos(activity.elapsed));
        self.maximum_nanos
            .fetch_max(nanos(activity.maximum), Ordering::Relaxed);
    }

    fn snapshot(&self) -> InferencePhaseSnapshot {
        InferencePhaseSnapshot {
            attempts_total: self.attempts.load(Ordering::Relaxed),
            errors_total: self.errors.load(Ordering::Relaxed),
            deadline_errors_total: self.deadline_errors.load(Ordering::Relaxed),
            elapsed_micros_total: self.elapsed_nanos.load(Ordering::Relaxed) / 1_000,
            elapsed_micros_max: self.maximum_nanos.load(Ordering::Relaxed) / 1_000,
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct ExecutionMetrics {
    admission: PhaseCounters,
    preparation: PhaseCounters,
    forward: PhaseCounters,
    postprocess: PhaseCounters,
    input_records: AtomicU64,
    active_tokens: AtomicU64,
    padded_tokens: AtomicU64,
}

impl ExecutionMetrics {
    /// Aggregate normal success/error exits once per batch, never per token.
    pub fn merge(&self, activity: &ExecutionActivity) {
        self.admission.merge(&activity.admission);
        self.preparation.merge(&activity.preparation);
        self.forward.merge(&activity.forward);
        self.postprocess.merge(&activity.postprocess);
        add(&self.input_records, activity.input_records);
        add(&self.active_tokens, activity.active_tokens);
        add(&self.padded_tokens, activity.padded_tokens);
    }

    pub fn snapshot(&self) -> InferenceExecutionSnapshot {
        InferenceExecutionSnapshot {
            cancellation: crate::CancellationSnapshot::default(),
            admission: self.admission.snapshot(),
            preparation: self.preparation.snapshot(),
            forward: self.forward.snapshot(),
            postprocess: self.postprocess.snapshot(),
            input_records_total: self.input_records.load(Ordering::Relaxed),
            active_tokens_total: self.active_tokens.load(Ordering::Relaxed),
            padded_tokens_total: self.padded_tokens.load(Ordering::Relaxed),
        }
    }
}

fn add(counter: &AtomicU64, value: u64) {
    if value != 0 {
        let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |old| {
            Some(old.saturating_add(value))
        });
    }
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}
