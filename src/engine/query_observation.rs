//! Engine execution counters. These are per call, never per row or per tenant.
use super::query_egress::increment;
use super::{Database, Error};
use serde::Serialize;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

const UPPER_US: [u64; 6] = [1_000, 5_000, 20_000, 100_000, 500_000, 1_000_000];
const BINS: usize = UPPER_US.len() + 1;
const LOG_PERIOD_MS: u64 = 60_000;
const SLOW_TARGET: &str = "cogniviumdb::slow_query";

/// JSON event formatter for the server and hosts using tracing-subscriber.
/// The standard formatter can include the caller's spans even for a root
/// event. Isolate slow query warnings without dropping context on other logs.
#[derive(Debug)]
pub struct QuerySafeJson;

impl<S> tracing_subscriber::fmt::FormatEvent<S, tracing_subscriber::fmt::format::JsonFields>
    for QuerySafeJson
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    fn format_event(
        &self,
        ctx: &tracing_subscriber::fmt::FmtContext<
            '_,
            S,
            tracing_subscriber::fmt::format::JsonFields,
        >,
        writer: tracing_subscriber::fmt::format::Writer<'_>,
        event: &tracing::Event<'_>,
    ) -> std::fmt::Result {
        let context = event.metadata().target() != SLOW_TARGET;
        tracing_subscriber::fmt::format::json()
            .with_current_span(context)
            .with_span_list(context)
            .format_event(ctx, writer, event)
    }
}

#[derive(Debug, Default)]
pub(super) struct Operations {
    query: Counters,
    retrieval: Counters,
    hybrid: Counters,
    frozen_hybrid: Counters,
    #[cfg(feature = "sql")]
    sql: Counters,
}

#[derive(Debug, Serialize)]
pub struct QueryOperationsSnapshot {
    pub slow_query_millis: u64,
    pub bucket_upper_micros: [u64; UPPER_US.len()],
    pub query: QueryCountersSnapshot,
    pub retrieval: QueryCountersSnapshot,
    pub hybrid: QueryCountersSnapshot,
    pub frozen_hybrid: QueryCountersSnapshot,
    #[cfg(feature = "sql")]
    pub sql: QueryCountersSnapshot,
}

#[derive(Debug, Default)]
struct Counters {
    started: AtomicU64,
    active: AtomicU64,
    succeeded: AtomicU64,
    failed: AtomicU64,
    deadlines: AtomicU64,
    budgets: AtomicU64,
    backpressure: AtomicU64,
    abandoned: AtomicU64,
    slow: AtomicU64,
    next_log_ms: AtomicU64,
    elapsed_us: AtomicU64,
    max_us: AtomicU64,
    bins: [AtomicU64; BINS],
    output: AtomicU64,
    scanned: AtomicU64,
    index_work: AtomicU64,
    index_io: AtomicU64,
}

#[derive(Debug, Serialize)]
pub struct QueryCountersSnapshot {
    pub started_total: u64,
    pub active: u64,
    pub succeeded_total: u64,
    pub failed_total: u64,
    /// Deadline, budget and backpressure are disjoint subsets of failures.
    pub deadlines_total: u64,
    pub budget_exceeded_total: u64,
    pub backpressure_total: u64,
    pub abandoned_total: u64,
    pub slow_total: u64,
    pub elapsed_micros_total: u64,
    pub max_elapsed_micros: u64,
    /// Non-cumulative bins. The last bin counts values above the last bound.
    pub latency_buckets: [u64; BINS],
    pub output_rows_total: u64,
    pub scanned_rows_total: u64,
    pub index_work_total: u64,
    pub index_io_bytes_total: u64,
}

#[derive(Clone, Copy)]
pub(super) enum Operation {
    Query,
    Retrieval,
    Hybrid,
    FrozenHybrid,
    #[cfg(feature = "sql")]
    Sql,
}

#[derive(Default)]
pub(super) struct Work {
    pub output: usize,
    pub scanned: usize,
    pub index_work: usize,
    pub index_io: u64,
}

pub(super) struct Observation<'a> {
    counters: &'a Counters,
    name: &'static str,
    started: Instant,
    threshold: u64,
    completed: bool,
}

impl Database {
    pub(super) fn observe_query(&self, operation: Operation, started: Instant) -> Observation<'_> {
        self.metrics
            .operations
            .start(operation, started, self.config.slow_query_millis)
    }
}

impl Operations {
    pub(super) fn snapshot(&self, threshold: u64) -> QueryOperationsSnapshot {
        QueryOperationsSnapshot {
            slow_query_millis: threshold,
            bucket_upper_micros: UPPER_US,
            query: self.query.snapshot(),
            retrieval: self.retrieval.snapshot(),
            hybrid: self.hybrid.snapshot(),
            frozen_hybrid: self.frozen_hybrid.snapshot(),
            #[cfg(feature = "sql")]
            sql: self.sql.snapshot(),
        }
    }

    fn start(&self, op: Operation, started: Instant, threshold: u64) -> Observation<'_> {
        let (counters, name) = match op {
            Operation::Query => (&self.query, "query"),
            Operation::Retrieval => (&self.retrieval, "retrieval"),
            Operation::Hybrid => (&self.hybrid, "hybrid"),
            Operation::FrozenHybrid => (&self.frozen_hybrid, "frozen_hybrid"),
            #[cfg(feature = "sql")]
            Operation::Sql => (&self.sql, "sql"),
        };
        increment(&counters.started, 1);
        counters.active.fetch_add(1, Relaxed);
        Observation {
            counters,
            name,
            started,
            threshold,
            completed: false,
        }
    }
}
impl Counters {
    fn snapshot(&self) -> QueryCountersSnapshot {
        QueryCountersSnapshot {
            started_total: self.started.load(Relaxed),
            active: self.active.load(Relaxed),
            succeeded_total: self.succeeded.load(Relaxed),
            failed_total: self.failed.load(Relaxed),
            deadlines_total: self.deadlines.load(Relaxed),
            budget_exceeded_total: self.budgets.load(Relaxed),
            backpressure_total: self.backpressure.load(Relaxed),
            abandoned_total: self.abandoned.load(Relaxed),
            slow_total: self.slow.load(Relaxed),
            elapsed_micros_total: self.elapsed_us.load(Relaxed),
            max_elapsed_micros: self.max_us.load(Relaxed),
            latency_buckets: std::array::from_fn(|i| self.bins[i].load(Relaxed)),
            output_rows_total: self.output.load(Relaxed),
            scanned_rows_total: self.scanned.load(Relaxed),
            index_work_total: self.index_work.load(Relaxed),
            index_io_bytes_total: self.index_io.load(Relaxed),
        }
    }
    fn reserve_log(&self, now: u64) -> bool {
        let next = self.next_log_ms.load(Relaxed);
        now >= next
            && self
                .next_log_ms
                .compare_exchange(next, now.saturating_add(LOG_PERIOD_MS), Relaxed, Relaxed)
                .is_ok()
    }
    fn failed(&self, error: &Error) -> &'static str {
        increment(&self.failed, 1);
        match error {
            Error::DeadlineExceeded => {
                increment(&self.deadlines, 1);
                "deadline"
            }
            Error::InvalidInput(message) if message == super::query::BUDGET_MESSAGE => {
                increment(&self.budgets, 1);
                "budget"
            }
            Error::Backpressure { code, .. } | Error::CodedConflict { code, .. }
                if matches!(code.as_str(), "SQL_BUDGET" | "BUDGET_EXCEEDED") =>
            {
                increment(&self.budgets, 1);
                "budget"
            }
            Error::Backpressure { .. } => {
                increment(&self.backpressure, 1);
                "backpressure"
            }
            _ => "error",
        }
    }
}

impl Observation<'_> {
    pub(super) fn complete(mut self, result: Result<Work, &Error>) {
        let c = self.counters;
        let status = match result {
            Ok(work) => {
                increment(&c.succeeded, 1);
                increment(&c.output, work.output as u64);
                increment(&c.scanned, work.scanned as u64);
                increment(&c.index_work, work.index_work as u64);
                increment(&c.index_io, work.index_io);
                "success"
            }
            Err(error) => c.failed(error),
        };
        self.finish(status, self.started.elapsed());
    }
    fn finish(&mut self, status: &'static str, elapsed: Duration) {
        self.completed = true;
        let c = self.counters;
        let us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        increment(&c.elapsed_us, us);
        if us > c.max_us.load(Relaxed) {
            c.max_us.fetch_max(us, Relaxed);
        }
        increment(&c.bins[UPPER_US.partition_point(|&limit| limit < us)], 1);
        let slow = self.threshold != 0 && elapsed >= Duration::from_millis(self.threshold);
        if slow {
            increment(&c.slow, 1);
        }
        c.active.fetch_sub(1, Relaxed);
        if slow && !std::thread::panicking() {
            static EPOCH: OnceLock<Instant> = OnceLock::new();
            let now = EPOCH.get_or_init(Instant::now).elapsed().as_millis() as u64;
            if c.reserve_log(now) {
                tracing::warn!(target: SLOW_TARGET, parent: None, operation=self.name, status, elapsed_micros=us, "slow query");
            }
        }
    }
}
impl Drop for Observation<'_> {
    fn drop(&mut self) {
        if !self.completed {
            increment(&self.counters.abandoned, 1);
            self.finish("abandoned", self.started.elapsed());
        }
    }
}

#[cfg(test)]
mod tests;
