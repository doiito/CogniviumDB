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
            return Err("daemon process identity changed during TLS load gate".into());
        }
        if sample.cpu_ticks < self.latest.cpu_ticks
            || sample.read_bytes < self.latest.read_bytes
            || sample.write_bytes < self.latest.write_bytes
        {
            return Err("daemon monotonic process counter regressed".into());
        }
        self.latest = sample;
        self.samples = self.samples.saturating_add(1);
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

    pub fn finish(self) -> Result<ResourceSummary, String> {
        let summary = self.finish_unchecked()?;
        validate(&summary)?;
        Ok(summary)
    }

    pub fn finish_unchecked(mut self) -> Result<ResourceSummary, String> {
        self.stop_and_join()?;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        let sample = ProcessResourceSnapshot::capture(state.baseline.pid)
            .map_err(|_| "final daemon resource snapshot is unavailable".to_owned())?;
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

fn validate(summary: &ResourceSummary) -> Result<(), String> {
    let baseline = summary.baseline;
    let final_sample = summary.final_sample;
    if final_sample.file_descriptors > baseline.file_descriptors.saturating_add(4) {
        return Err("daemon final file descriptors exceed baseline + 4".into());
    }
    if final_sample.threads > baseline.threads.saturating_add(2) {
        return Err("daemon final threads exceed baseline + 2".into());
    }
    if final_sample.rss_bytes > baseline.rss_bytes.saturating_add(16 * 1024 * 1024) {
        return Err("daemon final RSS exceeds baseline + 16 MiB".into());
    }
    if summary.peak_high_water_bytes > baseline.high_water_bytes.saturating_add(128 * 1024 * 1024) {
        return Err("daemon high-water RSS growth exceeds 128 MiB".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sampler_panic_is_not_silently_accepted_as_a_resource_report() {
        let state = ProcessResourceSnapshot::capture(std::process::id()).unwrap();
        let monitor = ResourceMonitor {
            stop: Arc::new(AtomicBool::new(false)),
            state: Arc::new(Mutex::new(ResourceState::new(state))),
            task: Some(std::thread::spawn(|| panic!("sampler failure"))),
        };
        assert!(monitor.finish_unchecked().is_err());
    }
}
