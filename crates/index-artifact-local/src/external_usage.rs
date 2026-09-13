use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_index_api::{ArtifactByteSource, ArtifactSourceUsage, ExternalWorkspaceUsage};

#[derive(Debug, Clone, Default)]
pub(crate) struct WorkspaceUsageCounters(Arc<WorkspaceUsageInner>);

#[derive(Debug, Default)]
struct WorkspaceUsageInner {
    scratch_write_calls: AtomicU64,
    scratch_written_bytes: AtomicU64,
    scratch_open_calls: AtomicU64,
    scratch_read_calls: AtomicU64,
    scratch_read_bytes: AtomicU64,
    scratch_read_errors: AtomicU64,
    scratch_remove_calls: AtomicU64,
    final_write_calls: AtomicU64,
    final_written_bytes: AtomicU64,
    final_open_calls: AtomicU64,
    final_read_calls: AtomicU64,
    final_read_bytes: AtomicU64,
    final_read_errors: AtomicU64,
}

impl WorkspaceUsageCounters {
    pub(crate) fn record_scratch_write(&self, bytes: u64) {
        increment(&self.0.scratch_write_calls, 1);
        increment(&self.0.scratch_written_bytes, bytes);
    }

    pub(crate) fn record_scratch_open(&self) {
        increment(&self.0.scratch_open_calls, 1);
    }

    pub(crate) fn record_verified_source(&self, usage: ArtifactSourceUsage) {
        increment(&self.0.scratch_read_calls, usage.read_calls);
        increment(&self.0.scratch_read_bytes, usage.read_bytes);
        increment(&self.0.scratch_read_errors, usage.read_errors);
    }

    pub(crate) fn record_scratch_remove(&self) {
        increment(&self.0.scratch_remove_calls, 1);
    }

    pub(crate) fn record_final_write(&self, bytes: u64) {
        increment(&self.0.final_write_calls, 1);
        increment(&self.0.final_written_bytes, bytes);
    }

    pub(crate) fn record_final_open(&self) {
        increment(&self.0.final_open_calls, 1);
    }

    pub(crate) fn record_verified_final_source(&self, usage: ArtifactSourceUsage) {
        increment(&self.0.final_read_calls, usage.read_calls);
        increment(&self.0.final_read_bytes, usage.read_bytes);
        increment(&self.0.final_read_errors, usage.read_errors);
    }

    pub(crate) fn meter(&self, source: Arc<dyn ArtifactByteSource>) -> Arc<dyn ArtifactByteSource> {
        Arc::new(MeteredSource {
            inner: source,
            counters: self.clone(),
            class: SourceClass::Scratch,
        })
    }

    pub(crate) fn meter_final(
        &self,
        source: Arc<dyn ArtifactByteSource>,
    ) -> Arc<dyn ArtifactByteSource> {
        Arc::new(MeteredSource {
            inner: source,
            counters: self.clone(),
            class: SourceClass::Final,
        })
    }

    pub(crate) fn snapshot(&self) -> ExternalWorkspaceUsage {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        ExternalWorkspaceUsage {
            workspace_peak_bytes: 0,
            scratch_peak_bytes: 0,
            scratch_peak_entries: 0,
            scratch_write_calls: load(&self.0.scratch_write_calls),
            scratch_written_bytes: load(&self.0.scratch_written_bytes),
            scratch_open_calls: load(&self.0.scratch_open_calls),
            scratch_read_calls: load(&self.0.scratch_read_calls),
            scratch_read_bytes: load(&self.0.scratch_read_bytes),
            scratch_read_errors: load(&self.0.scratch_read_errors),
            scratch_remove_calls: load(&self.0.scratch_remove_calls),
            final_write_calls: load(&self.0.final_write_calls),
            final_written_bytes: load(&self.0.final_written_bytes),
            final_open_calls: load(&self.0.final_open_calls),
            final_read_calls: load(&self.0.final_read_calls),
            final_read_bytes: load(&self.0.final_read_bytes),
            final_read_errors: load(&self.0.final_read_errors),
        }
    }
}

#[derive(Debug)]
struct MeteredSource {
    inner: Arc<dyn ArtifactByteSource>,
    counters: WorkspaceUsageCounters,
    class: SourceClass,
}

#[derive(Debug, Clone, Copy)]
enum SourceClass {
    Scratch,
    Final,
}

impl ArtifactByteSource for MeteredSource {
    fn len(&self) -> u64 {
        self.inner.len()
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let (calls, bytes, errors) = match self.class {
            SourceClass::Scratch => (
                &self.counters.0.scratch_read_calls,
                &self.counters.0.scratch_read_bytes,
                &self.counters.0.scratch_read_errors,
            ),
            SourceClass::Final => (
                &self.counters.0.final_read_calls,
                &self.counters.0.final_read_bytes,
                &self.counters.0.final_read_errors,
            ),
        };
        increment(calls, 1);
        match self.inner.read_exact_at(offset, output) {
            Ok(()) => {
                increment(bytes, u64::try_from(output.len()).unwrap_or(u64::MAX));
                Ok(())
            }
            Err(error) => {
                increment(errors, 1);
                Err(error)
            }
        }
    }

    fn backend_name(&self) -> &'static str {
        self.inner.backend_name()
    }

    fn usage(&self) -> ArtifactSourceUsage {
        self.inner.usage()
    }
}

fn increment(counter: &AtomicU64, amount: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(amount))
    });
}
