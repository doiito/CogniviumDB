use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};

use cognivium_testkit::process_resource::ProcessResourceSnapshot;
use serde::Serialize;

use super::plan::ResourceLimits;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceSummary {
    pub baseline: ProcessResourceSnapshot,
    pub final_sample: ProcessResourceSnapshot,
    pub samples: u64,
    pub peak_rss_bytes: u64,
    pub peak_high_water_bytes: u64,
    pub peak_file_descriptors: u64,
    pub peak_threads: u64,
}

#[derive(Debug)]
struct ResourceState {
    baseline: ProcessResourceSnapshot,
    latest: ProcessResourceSnapshot,
    samples: u64,
    peak_rss_bytes: u64,
    peak_high_water_bytes: u64,
    peak_file_descriptors: u64,
    peak_threads: u64,
    error: Option<String>,
}

impl ResourceState {
    fn new(sample: ProcessResourceSnapshot) -> Self {
        Self {
            baseline: sample,
            latest: sample,
            samples: 1,
            peak_rss_bytes: sample.rss_bytes,
            peak_high_water_bytes: sample.high_water_bytes,
            peak_file_descriptors: sample.file_descriptors,
            peak_threads: sample.threads,
            error: None,
        }
    }

    fn observe(&mut self, sample: ProcessResourceSnapshot) -> Result<(), String> {
        if sample.pid != self.baseline.pid || sample.start_ticks != self.baseline.start_ticks {
            return Err("daemon process identity changed during multi-database gate".into());
        }
        if sample.cpu_ticks < self.latest.cpu_ticks
            || sample.read_bytes < self.latest.read_bytes
            || sample.write_bytes < self.latest.write_bytes
        {
            return Err("daemon monotonic process counter regressed".into());
        }
        self.latest = sample;
        self.samples = self
            .samples
            .checked_add(1)
            .ok_or_else(|| "resource sample count overflows".to_owned())?;
        self.peak_rss_bytes = self.peak_rss_bytes.max(sample.rss_bytes);
        self.peak_high_water_bytes = self.peak_high_water_bytes.max(sample.high_water_bytes);
        self.peak_file_descriptors = self.peak_file_descriptors.max(sample.file_descriptors);
        self.peak_threads = self.peak_threads.max(sample.threads);
        Ok(())
    }
}

#[derive(Debug)]
pub struct ResourceMonitor {
    stop: Arc<AtomicBool>,
    state: Arc<Mutex<ResourceState>>,
    task: Option<JoinHandle<()>>,
}

impl ResourceMonitor {
    pub fn start(pid: u32, interval: Duration) -> Result<Self, String> {
        if interval.is_zero() {
            return Err("resource sample interval must be nonzero".into());
        }
        let baseline = ProcessResourceSnapshot::capture(pid)
            .map_err(|error| format!("capture daemon resource baseline: {error}"))?;
        let state = Arc::new(Mutex::new(ResourceState::new(baseline)));
        let stop = Arc::new(AtomicBool::new(false));
        let task_state = state.clone();
        let task_stop = stop.clone();
        let task = std::thread::spawn(move || {
            while !task_stop.load(Ordering::Acquire) {
                std::thread::sleep(interval);
                let observation = ProcessResourceSnapshot::capture(pid)
                    .map_err(|error| format!("sample daemon process resources: {error}"));
                let mut state = task_state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match observation.and_then(|sample| state.observe(sample)) {
                    Ok(()) => {}
                    Err(error) => {
                        state.error = Some(error);
                        break;
                    }
                }
            }
        });
        Ok(Self {
            stop,
            state,
            task: Some(task),
        })
    }

    pub fn finish_before_stop(
        mut self,
        limits: &ResourceLimits,
        databases: usize,
    ) -> Result<ResourceSummary, String> {
        self.stop_and_join()?;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        let sample = ProcessResourceSnapshot::capture(state.baseline.pid)
            .map_err(|error| format!("capture final daemon resource sample: {error}"))?;
        state.observe(sample)?;
        let summary = ResourceSummary {
            baseline: state.baseline,
            final_sample: state.latest,
            samples: state.samples,
            peak_rss_bytes: state.peak_rss_bytes,
            peak_high_water_bytes: state.peak_high_water_bytes,
            peak_file_descriptors: state.peak_file_descriptors,
            peak_threads: state.peak_threads,
        };
        validate(&summary, limits, databases)?;
        Ok(summary)
    }

    fn stop_and_join(&mut self) -> Result<(), String> {
        self.stop.store(true, Ordering::Release);
        if let Some(task) = self.task.take() {
            task.join()
                .map_err(|_| "resource sampler thread panicked".to_owned())?;
        }
        Ok(())
    }
}

impl Drop for ResourceMonitor {
    fn drop(&mut self) {
        let _ = self.stop_and_join();
    }
}

fn validate(
    summary: &ResourceSummary,
    limits: &ResourceLimits,
    databases: usize,
) -> Result<(), String> {
    if summary.samples < 2 {
        return Err("resource sampler produced fewer than two samples".into());
    }
    if summary.peak_high_water_bytes > limits.maximum_high_water_bytes(databases)? {
        return Err("daemon high-water RSS exceeded the frozen limit".into());
    }
    if summary.peak_file_descriptors > limits.maximum_file_descriptors(databases)? {
        return Err("daemon file descriptors exceeded the frozen limit".into());
    }
    if summary.peak_threads > limits.maximum_threads {
        return Err("daemon threads exceeded the frozen limit".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resource_validation_rejects_each_frozen_limit() {
        let baseline = ProcessResourceSnapshot {
            pid: 1,
            start_ticks: 1,
            rss_bytes: 1,
            high_water_bytes: 1,
            file_descriptors: 1,
            threads: 1,
            cpu_ticks: 1,
            read_bytes: 1,
            write_bytes: 1,
        };
        let limits = ResourceLimits {
            base_high_water_bytes: 10,
            per_database_high_water_bytes: 5,
            base_file_descriptors: 10,
            per_database_file_descriptors: 5,
            maximum_threads: 20,
        };
        let mut summary = ResourceSummary {
            baseline,
            final_sample: baseline,
            samples: 2,
            peak_rss_bytes: 1,
            peak_high_water_bytes: 20,
            peak_file_descriptors: 20,
            peak_threads: 20,
        };
        assert!(validate(&summary, &limits, 2).is_ok());
        summary.peak_high_water_bytes += 1;
        assert!(validate(&summary, &limits, 2).is_err());
        summary.peak_high_water_bytes -= 1;
        summary.peak_file_descriptors += 1;
        assert!(validate(&summary, &limits, 2).is_err());
        summary.peak_file_descriptors -= 1;
        summary.peak_threads += 1;
        assert!(validate(&summary, &limits, 2).is_err());
        summary.peak_threads -= 1;
        summary.samples = 1;
        assert!(validate(&summary, &limits, 2).is_err());
    }
}
