use std::time::{Duration, Instant};

use cognivium_common::Result;
use cognivium_index_api::sparse::SparseDocument;
use cognivium_index_api::{
    ExternalBuildProjection, ExternalBuildSourceShape, IndexDelta, IndexDeltaSource,
};

/// Attempt-local counters, including work that never reaches a published receipt.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct SourceActivity {
    pub calls: u64,
    pub records: u64,
    pub errors: u64,
    pub deadline_errors: u64,
    pub elapsed: Duration,
    pub max_elapsed: Duration,
}

impl SourceActivity {
    fn record<T>(&mut self, result: &Result<Option<T>>, elapsed: Duration) {
        self.calls = self.calls.saturating_add(1);
        match result {
            Ok(Some(_)) => self.records = self.records.saturating_add(1),
            Ok(None) => {}
            Err(error) => {
                self.errors = self.errors.saturating_add(1);
                if error.code == "DEADLINE_EXCEEDED" {
                    self.deadline_errors = self.deadline_errors.saturating_add(1);
                }
            }
        }
        // Preserve sub-microsecond pulls until the attempt aggregate is exported.
        self.elapsed = self.elapsed.saturating_add(elapsed);
        self.max_elapsed = self.max_elapsed.max(elapsed);
    }
}

pub(crate) struct ObservedSource<'a> {
    inner: &'a mut dyn IndexDeltaSource,
    pub activity: SourceActivity,
}

impl<'a> ObservedSource<'a> {
    pub fn new(inner: &'a mut dyn IndexDeltaSource) -> Self {
        Self {
            inner,
            activity: SourceActivity::default(),
        }
    }
}

impl IndexDeltaSource for ObservedSource<'_> {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.inner.shape()
    }

    fn projection(&self) -> Option<&ExternalBuildProjection> {
        self.inner.projection()
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        let started = Instant::now();
        let result = self.inner.next();
        self.activity.record(&result, started.elapsed());
        result
    }

    fn next_sparse(&mut self) -> Result<Option<SparseDocument>> {
        let started = Instant::now();
        let result = self.inner.next_sparse();
        self.activity.record(&result, started.elapsed());
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::StableError;
    use cognivium_types::CommitSeq;

    struct Source {
        calls: usize,
    }

    impl IndexDeltaSource for Source {
        fn shape(&self) -> ExternalBuildSourceShape {
            ExternalBuildSourceShape {
                snapshot: CommitSeq(17),
                maximum_records: 0,
                maximum_input_bytes: 0,
                maximum_record_bytes: 0,
                maximum_text_bytes: 0,
            }
        }
        fn next(&mut self) -> Result<Option<IndexDelta>> {
            self.calls += 1;
            Ok(None)
        }
        fn next_sparse(&mut self) -> Result<Option<SparseDocument>> {
            self.calls += 1;
            Err(StableError::new("DEADLINE_EXCEEDED", "original failure"))
        }
    }

    #[test]
    fn observation_never_prefetches_or_changes_errors_and_empty_source() {
        let mut source = Source { calls: 0 };
        let mut observed = ObservedSource::new(&mut source);
        assert_eq!(observed.shape().snapshot, CommitSeq(17));
        assert!(observed.projection().is_none());
        assert_eq!(observed.activity.calls, 0);
        assert!(observed.next().unwrap().is_none());
        let error = observed.next_sparse().unwrap_err();
        assert_eq!(error.code, "DEADLINE_EXCEEDED");
        assert_eq!(error.message, "original failure");
        assert_eq!(observed.activity.calls, 2);
        assert_eq!(observed.activity.records, 0);
        assert_eq!(observed.activity.errors, 1);
        assert_eq!(observed.activity.deadline_errors, 1);
        assert_eq!(source.calls, 2);
    }

    #[test]
    fn failed_progress_and_time_saturate_without_becoming_published_records() {
        let mut activity = SourceActivity::default();
        activity.record(&Ok(Some(3)), Duration::from_micros(8));
        activity.record::<u8>(
            &Err(StableError::new("SOURCE_FAILURE", "secret")),
            Duration::from_micros(9),
        );
        assert_eq!(
            (activity.calls, activity.records, activity.errors),
            (2, 1, 1)
        );
        assert_eq!(
            (
                activity.elapsed.as_micros(),
                activity.max_elapsed.as_micros()
            ),
            (17, 9)
        );
        assert_eq!(activity.deadline_errors, 0);
        activity.calls = u64::MAX;
        activity.elapsed = Duration::MAX;
        activity.record::<u8>(&Ok(None), Duration::MAX);
        assert_eq!(activity.calls, u64::MAX);
        assert_eq!(activity.elapsed, Duration::MAX);
    }

    #[test]
    fn sub_microsecond_work_is_preserved_until_attempt_export() {
        let mut activity = SourceActivity::default();
        for _ in 0..100 {
            activity.record::<u8>(&Ok(None), Duration::from_nanos(123));
        }
        assert_eq!(activity.elapsed.as_nanos(), 12_300);
        assert_eq!(activity.elapsed.as_micros(), 12);
        assert_eq!(activity.max_elapsed.as_nanos(), 123);
    }
}
