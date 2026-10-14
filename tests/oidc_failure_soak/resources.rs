use std::fs;
use std::io;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use super::plan::SoakPlan;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessSnapshot {
    pub pid: u32,
    pub start_ticks: u64,
    pub rss_bytes: u64,
    pub high_water_bytes: u64,
    pub file_descriptors: u64,
    pub threads: u64,
    pub cpu_ticks: u64,
    pub read_bytes: u64,
    pub write_bytes: u64,
}

impl ProcessSnapshot {
    pub fn capture(pid: u32) -> io::Result<Self> {
        let root = PathBuf::from(format!("/proc/{pid}"));
        let status = bounded_read(root.join("status"), 128 * 1024)?;
        let stat = bounded_read(root.join("stat"), 128 * 1024)?;
        let io = bounded_read(root.join("io"), 128 * 1024)?;
        let (cpu_ticks, start_ticks) = parse_stat(&stat)?;
        Ok(Self {
            pid,
            start_ticks,
            rss_bytes: status_kib(&status, "VmRSS:")?,
            high_water_bytes: status_kib(&status, "VmHWM:")?,
            file_descriptors: u64::try_from(fs::read_dir(root.join("fd"))?.count())
                .map_err(io::Error::other)?,
            threads: status_unsigned(&status, "Threads:")?,
            cpu_ticks,
            read_bytes: named_unsigned(&io, "read_bytes:")?,
            write_bytes: named_unsigned(&io, "write_bytes:")?,
        })
    }
}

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

fn bounded_read(path: PathBuf, maximum: u64) -> io::Result<String> {
    use std::io::Read as _;
    let mut bytes = Vec::new();
    fs::File::open(path)?
        .take(maximum.saturating_add(1))
        .read_to_end(&mut bytes)?;
    if u64::try_from(bytes.len()).map_err(io::Error::other)? > maximum {
        return Err(io::Error::other("proc file exceeds bound"));
    }
    String::from_utf8(bytes).map_err(io::Error::other)
}

fn status_kib(text: &str, name: &str) -> io::Result<u64> {
    let line = unique_line(text, name)?;
    let mut fields = line.split_whitespace();
    let value = fields
        .next()
        .ok_or_else(|| io::Error::other("status value missing"))?
        .parse::<u64>()
        .map_err(io::Error::other)?;
    if fields.next() != Some("kB") || fields.next().is_some() {
        return Err(io::Error::other("status memory unit is invalid"));
    }
    value
        .checked_mul(1024)
        .ok_or_else(|| io::Error::other("status memory overflows"))
}

fn status_unsigned(text: &str, name: &str) -> io::Result<u64> {
    let line = unique_line(text, name)?;
    if line.split_whitespace().count() != 1 {
        return Err(io::Error::other("status integer has trailing fields"));
    }
    line.trim().parse::<u64>().map_err(io::Error::other)
}

fn named_unsigned(text: &str, name: &str) -> io::Result<u64> {
    unique_line(text, name)?
        .trim()
        .parse::<u64>()
        .map_err(io::Error::other)
}

fn unique_line<'a>(text: &'a str, name: &str) -> io::Result<&'a str> {
    let mut values = text.lines().filter_map(|line| line.strip_prefix(name));
    let value = values
        .next()
        .ok_or_else(|| io::Error::other(format!("{name} is missing")))?;
    if values.next().is_some() {
        return Err(io::Error::other(format!("{name} is duplicated")));
    }
    Ok(value)
}

fn parse_stat(text: &str) -> io::Result<(u64, u64)> {
    let close = text
        .rfind(')')
        .ok_or_else(|| io::Error::other("proc stat command is malformed"))?;
    let fields = text
        .get(close + 1..)
        .ok_or_else(|| io::Error::other("proc stat suffix is missing"))?
        .split_whitespace()
        .collect::<Vec<_>>();
    if fields.len() <= 19 {
        return Err(io::Error::other("proc stat fields are missing"));
    }
    let unsigned = |index: usize| {
        fields[index]
            .parse::<u64>()
            .map_err(|_| io::Error::other("proc stat field is invalid"))
    };
    let cpu = unsigned(11)?
        .checked_add(unsigned(12)?)
        .ok_or_else(|| io::Error::other("proc CPU ticks overflow"))?;
    Ok((cpu, unsigned(19)?))
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proc_parsers_reject_missing_duplicate_and_wrong_units() {
        assert_eq!(status_kib("VmRSS:\t4 kB\n", "VmRSS:").unwrap(), 4096);
        assert_eq!(status_unsigned("Threads:\t7\n", "Threads:").unwrap(), 7);
        assert!(status_kib("VmRSS: 4 MB\n", "VmRSS:").is_err());
        assert!(status_kib("VmRSS: 4 kB\nVmRSS: 5 kB\n", "VmRSS:").is_err());
        assert!(status_unsigned("Threads: 7 extra\n", "Threads:").is_err());
    }

    #[test]
    fn stat_parser_handles_spaces_and_checked_cpu() {
        let mut fields = vec!["S".to_owned(); 20];
        fields[11] = "9".to_owned();
        fields[12] = "7".to_owned();
        fields[19] = "123".to_owned();
        let text = format!("42 (name with spaces) {}", fields.join(" "));
        assert_eq!(parse_stat(&text).unwrap(), (16, 123));
        assert!(parse_stat("42 malformed").is_err());
    }

    #[test]
    fn captures_current_process_without_sentinel_zeros() {
        let snapshot = ProcessSnapshot::capture(std::process::id()).unwrap();
        assert_eq!(snapshot.pid, std::process::id());
        assert!(snapshot.start_ticks > 0);
        assert!(snapshot.rss_bytes > 0);
        assert!(snapshot.high_water_bytes >= snapshot.rss_bytes);
        assert!(snapshot.file_descriptors > 0);
        assert!(snapshot.threads > 0);
    }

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
