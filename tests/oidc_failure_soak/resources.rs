use std::time::{Duration, Instant};

use serde::Serialize;

use super::plan::SoakPlan;
pub use cognivium_testkit::process_resource::ProcessResourceSnapshot as ProcessSnapshot;

#[derive(Debug, Clone, Copy, Serialize)]
pub struct ProcessSummary {
    pub pid: u32,
    pub start_ticks: u64,
    pub samples: u64,
    pub elapsed_millis: u64,
    pub baseline_rss_bytes: u64,
    pub peak_rss_bytes: u64,
    pub final_rss_bytes: u64,
    pub peak_high_water_bytes: u64,
    pub rss_slope_bytes_per_hour: Option<i64>,
    pub rss_trend_assessment: &'static str,
    pub baseline_file_descriptors: u64,
    pub peak_file_descriptors: u64,
    pub final_file_descriptors: u64,
    pub baseline_threads: u64,
    pub peak_threads: u64,
    pub final_threads: u64,
    pub cpu_ticks: u64,
    pub read_bytes: u64,
    pub write_bytes: u64,
}

#[derive(Debug)]
pub struct ProcessTracker {
    baseline: ProcessSnapshot,
    latest: ProcessSnapshot,
    peak_rss: u64,
    peak_hwm: u64,
    peak_fds: u64,
    peak_threads: u64,
    samples: u64,
    started: Instant,
    ticks_per_second: u64,
    rss_observations: Vec<(u64, u64)>,
}

impl ProcessTracker {
    pub fn new(snapshot: ProcessSnapshot, ticks_per_second: u64) -> Result<Self, String> {
        if ticks_per_second == 0 {
            return Err("CLK_TCK must be nonzero".to_owned());
        }
        Ok(Self {
            baseline: snapshot,
            latest: snapshot,
            peak_rss: snapshot.rss_bytes,
            peak_hwm: snapshot.high_water_bytes,
            peak_fds: snapshot.file_descriptors,
            peak_threads: snapshot.threads,
            samples: 1,
            started: Instant::now(),
            ticks_per_second,
            rss_observations: vec![(0, snapshot.rss_bytes)],
        })
    }

    pub fn observe(&mut self, snapshot: ProcessSnapshot, plan: &SoakPlan) -> Result<(), String> {
        if snapshot.pid != self.baseline.pid || snapshot.start_ticks != self.baseline.start_ticks {
            return Err("daemon process identity changed without a segment boundary".to_owned());
        }
        for (name, before, after) in [
            ("cpu", self.latest.cpu_ticks, snapshot.cpu_ticks),
            ("read bytes", self.latest.read_bytes, snapshot.read_bytes),
            ("write bytes", self.latest.write_bytes, snapshot.write_bytes),
        ] {
            if after < before {
                return Err(format!("daemon {name} counter regressed"));
            }
        }
        if snapshot.high_water_bytes > plan.maximum_rss_bytes {
            return Err("daemon high-water RSS exceeded the absolute limit".to_owned());
        }
        if snapshot.rss_bytes
            > self
                .baseline
                .rss_bytes
                .saturating_add(plan.maximum_rss_growth_bytes)
        {
            return Err("daemon RSS growth exceeded the limit".to_owned());
        }
        if snapshot.file_descriptors
            > self
                .baseline
                .file_descriptors
                .saturating_add(plan.maximum_fd_growth)
        {
            return Err("daemon file descriptor growth exceeded the limit".to_owned());
        }
        if snapshot.threads
            > self
                .baseline
                .threads
                .saturating_add(plan.maximum_thread_growth)
        {
            return Err("daemon thread growth exceeded the limit".to_owned());
        }
        self.latest = snapshot;
        self.peak_rss = self.peak_rss.max(snapshot.rss_bytes);
        self.peak_hwm = self.peak_hwm.max(snapshot.high_water_bytes);
        self.peak_fds = self.peak_fds.max(snapshot.file_descriptors);
        self.peak_threads = self.peak_threads.max(snapshot.threads);
        self.samples = self.samples.saturating_add(1);
        self.rss_observations
            .push((millis(self.started.elapsed()), snapshot.rss_bytes));
        Ok(())
    }

    pub const fn latest(&self) -> ProcessSnapshot {
        self.latest
    }

    pub fn finish(self, plan: &SoakPlan) -> Result<ProcessSummary, String> {
        if self.latest.rss_bytes
            > self
                .baseline
                .rss_bytes
                .saturating_add(plan.maximum_rss_final_growth_bytes)
        {
            return Err("daemon final RSS growth exceeded the stable limit".to_owned());
        }
        if self.latest.file_descriptors
            > self
                .baseline
                .file_descriptors
                .saturating_add(plan.maximum_fd_final_growth)
        {
            return Err("daemon final file descriptor growth exceeded the stable limit".to_owned());
        }
        if self.latest.threads
            > self
                .baseline
                .threads
                .saturating_add(plan.maximum_thread_final_growth)
        {
            return Err("daemon final thread growth exceeded the stable limit".to_owned());
        }
        let elapsed = self.started.elapsed();
        let elapsed_millis = millis(elapsed);
        let cpu_ticks = self
            .latest
            .cpu_ticks
            .checked_sub(self.baseline.cpu_ticks)
            .ok_or_else(|| "daemon CPU counter regressed".to_owned())?;
        let allowed_ticks = u128::from(self.ticks_per_second)
            .saturating_mul(elapsed.as_millis())
            .saturating_mul(u128::from(plan.maximum_cpu_basis_points))
            / 1_000
            / 10_000;
        if u128::from(cpu_ticks) > allowed_ticks.saturating_add(2) {
            return Err("daemon CPU utilization exceeded the limit".to_owned());
        }
        let rss_slope_bytes_per_hour = rss_slope(&self.rss_observations, elapsed);
        if rss_slope_bytes_per_hour.is_some_and(|slope| {
            slope > i64::try_from(plan.maximum_rss_slope_bytes_per_hour).unwrap_or(i64::MAX)
        }) {
            return Err("daemon RSS linear drift exceeded the limit".to_owned());
        }
        Ok(ProcessSummary {
            pid: self.latest.pid,
            start_ticks: self.latest.start_ticks,
            samples: self.samples,
            elapsed_millis,
            baseline_rss_bytes: self.baseline.rss_bytes,
            peak_rss_bytes: self.peak_rss,
            final_rss_bytes: self.latest.rss_bytes,
            peak_high_water_bytes: self.peak_hwm,
            rss_slope_bytes_per_hour,
            rss_trend_assessment: if rss_slope_bytes_per_hour.is_some() {
                "pass"
            } else {
                "insufficient_duration"
            },
            baseline_file_descriptors: self.baseline.file_descriptors,
            peak_file_descriptors: self.peak_fds,
            final_file_descriptors: self.latest.file_descriptors,
            baseline_threads: self.baseline.threads,
            peak_threads: self.peak_threads,
            final_threads: self.latest.threads,
            cpu_ticks,
            read_bytes: self
                .latest
                .read_bytes
                .saturating_sub(self.baseline.read_bytes),
            write_bytes: self
                .latest
                .write_bytes
                .saturating_sub(self.baseline.write_bytes),
        })
    }
}

fn rss_slope(observations: &[(u64, u64)], elapsed: Duration) -> Option<i64> {
    const MINIMUM_TREND_DURATION: Duration = Duration::from_secs(30 * 60);
    const WARMUP_MILLIS: u64 = 5 * 60 * 1_000;

    if elapsed < MINIMUM_TREND_DURATION {
        return None;
    }
    let retained = observations
        .iter()
        .copied()
        .filter(|(millis, _)| *millis >= WARMUP_MILLIS)
        .collect::<Vec<_>>();
    if retained.len() < 30 {
        return None;
    }
    let count = retained.len() as f64;
    let mean_x = retained.iter().map(|(x, _)| *x as f64).sum::<f64>() / count;
    let mean_y = retained.iter().map(|(_, y)| *y as f64).sum::<f64>() / count;
    let mut covariance = 0.0_f64;
    let mut variance = 0.0_f64;
    for (x, y) in retained {
        let centered_x = x as f64 - mean_x;
        covariance += centered_x * (y as f64 - mean_y);
        variance += centered_x * centered_x;
    }
    if variance <= f64::EPSILON {
        return None;
    }
    Some((covariance / variance * 3_600_000.0).round() as i64)
}

pub fn ticks_per_second() -> Result<u64, String> {
    let output = std::process::Command::new("getconf")
        .arg("CLK_TCK")
        .output()
        .map_err(|error| format!("run getconf: {error}"))?;
    if !output.status.success() {
        return Err("getconf CLK_TCK failed".to_owned());
    }
    String::from_utf8(output.stdout)
        .map_err(|_| "CLK_TCK is not UTF-8".to_owned())?
        .trim()
        .parse::<u64>()
        .map_err(|_| "CLK_TCK is invalid".to_owned())
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rss_slope_ignores_warmup_and_reports_hourly_linear_drift() {
        let observations = (0_u64..=40)
            .map(|minute| {
                let millis = minute * 60_000;
                let rss = if minute < 5 {
                    1_000
                } else {
                    2_000 + (minute - 5) * 100
                };
                (millis, rss)
            })
            .collect::<Vec<_>>();
        assert_eq!(
            rss_slope(&observations, Duration::from_secs(40 * 60)),
            Some(6_000)
        );
        assert_eq!(rss_slope(&observations, Duration::from_secs(29 * 60)), None);
    }
}
