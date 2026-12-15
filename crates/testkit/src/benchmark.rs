//! Shared, non-production reporting for opt-in CPU/component experiments.
pub mod block_device;
pub mod native_architecture;
pub mod process_memory;
pub mod replication_hdd;
pub mod replication_hdd_operational;

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::process::Command;

use serde::Serialize;
use serde_json::{Value, json};

pub fn command(program: &str, args: &[&str]) -> io::Result<String> {
    let output = Command::new(program).args(args).output()?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "environment command failed: {program}"
        )));
    }
    String::from_utf8(output.stdout)
        .map(|value| value.trim().to_owned())
        .map_err(io::Error::other)
}

/// Linux process storage accounting, not physical media/RAID write amplification.
/// None explicitly reports an unavailable counter; it is never replaced by zero.
pub fn process_storage_bytes() -> Option<[u64; 2]> {
    let text = std::fs::read_to_string("/proc/self/io").ok()?;
    let field = |name| {
        text.lines()
            .find_map(|line| line.strip_prefix(name)?.trim().parse().ok())
    };
    Some([field("read_bytes:")?, field("write_bytes:")?])
}

/// Process-wide Linux read/write syscall accounting; excludes fsync and device requests.
/// The reads used to observe /proc/self/io are themselves included in syscr.
pub fn process_io_counters() -> Option<ProcessIoCounters> {
    parse_io_counters(&std::fs::read_to_string("/proc/self/io").ok()?)
}

#[derive(Debug, Clone, Copy)]
pub struct ProcessIoCounters {
    pub storage_bytes: [u64; 2],
    pub read_write_calls: [u64; 2],
}

/// A bounded snapshot of Linux pressure-stall information for the I/O class.
/// Percentages are point-in-time kernel observations, not process attribution.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct IoPressureSnapshot {
    pub some: IoPressureLine,
    pub full: IoPressureLine,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct IoPressureLine {
    pub avg10: f64,
    pub avg60: f64,
    pub avg300: f64,
    pub total_micros: u64,
}

impl IoPressureSnapshot {
    pub fn capture() -> io::Result<Self> {
        let mut text = String::new();
        std::fs::File::open("/proc/pressure/io")?
            .take(4097)
            .read_to_string(&mut text)?;
        Self::parse(&text)
    }

    pub fn parse(text: &str) -> io::Result<Self> {
        if text.len() > 4096 {
            return Err(invalid_pressure());
        }
        let mut lines = text.lines();
        let some = parse_pressure_line(lines.next(), "some")?;
        let full = parse_pressure_line(lines.next(), "full")?;
        if lines.next().is_some() {
            return Err(invalid_pressure());
        }
        Ok(Self { some, full })
    }
}

fn parse_pressure_line(line: Option<&str>, expected: &str) -> io::Result<IoPressureLine> {
    let mut fields = line.ok_or_else(invalid_pressure)?.split_whitespace();
    if fields.next() != Some(expected) {
        return Err(invalid_pressure());
    }
    let mut number = |name: &str| -> io::Result<f64> {
        let field = fields.next().ok_or_else(invalid_pressure)?;
        let value = field
            .strip_prefix(name)
            .ok_or_else(invalid_pressure)?
            .parse::<f64>()
            .map_err(|_| invalid_pressure())?;
        if !value.is_finite() || !(0.0..=100.0).contains(&value) {
            return Err(invalid_pressure());
        }
        Ok(value)
    };
    let avg10 = number("avg10=")?;
    let avg60 = number("avg60=")?;
    let avg300 = number("avg300=")?;
    let total = fields
        .next()
        .and_then(|field| field.strip_prefix("total="))
        .ok_or_else(invalid_pressure)?
        .parse::<u64>()
        .map_err(|_| invalid_pressure())?;
    if fields.next().is_some() {
        return Err(invalid_pressure());
    }
    Ok(IoPressureLine {
        avg10,
        avg60,
        avg300,
        total_micros: total,
    })
}

fn invalid_pressure() -> io::Error {
    io::Error::other("I/O pressure observation is absent, invalid or oversized")
}

/// Linux current-thread CPU execution and scheduler delay counters.
///
/// This is deliberately test-only evidence. Callers must not silently replace
/// an unavailable or malformed counter with a process-wide approximation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ThreadSchedstat {
    pub execution_ns: u64,
    pub run_delay_ns: u64,
    pub timeslices: u64,
}

pub fn current_thread_schedstat() -> io::Result<ThreadSchedstat> {
    parse_thread_schedstat(&std::fs::read_to_string("/proc/thread-self/schedstat")?)
}

pub fn parse_thread_schedstat(text: &str) -> io::Result<ThreadSchedstat> {
    let mut fields = text.split_whitespace();
    let mut next = || {
        fields
            .next()
            .ok_or_else(|| io::Error::other("schedstat field is missing"))?
            .parse::<u64>()
            .map_err(|_| io::Error::other("schedstat field is not u64"))
    };
    let value = ThreadSchedstat {
        execution_ns: next()?,
        run_delay_ns: next()?,
        timeslices: next()?,
    };
    if fields.next().is_some() {
        return Err(io::Error::other("schedstat has trailing fields"));
    }
    Ok(value)
}

pub fn thread_schedstat_delta(
    before: ThreadSchedstat,
    after: ThreadSchedstat,
) -> io::Result<ThreadSchedstat> {
    Ok(ThreadSchedstat {
        execution_ns: after
            .execution_ns
            .checked_sub(before.execution_ns)
            .ok_or_else(|| io::Error::other("schedstat execution time regressed"))?,
        run_delay_ns: after
            .run_delay_ns
            .checked_sub(before.run_delay_ns)
            .ok_or_else(|| io::Error::other("schedstat run delay regressed"))?,
        timeslices: after
            .timeslices
            .checked_sub(before.timeslices)
            .ok_or_else(|| io::Error::other("schedstat timeslices regressed"))?,
    })
}

pub fn thread_schedstat_report(samples: &[ThreadSchedstat]) -> Value {
    let execution = samples
        .iter()
        .map(|sample| sample.execution_ns)
        .collect::<Vec<_>>();
    let delay = samples
        .iter()
        .map(|sample| sample.run_delay_ns)
        .collect::<Vec<_>>();
    let timeslices = samples
        .iter()
        .map(|sample| sample.timeslices)
        .collect::<Vec<_>>();
    json!({
        "execution":distribution(&execution),
        "run_delay":distribution(&delay),
        "timeslices":distribution(&timeslices),
        "samples":samples,
    })
}

fn parse_io_counters(text: &str) -> Option<ProcessIoCounters> {
    let field = |name| {
        text.lines()
            .find_map(|line| line.strip_prefix(name)?.trim().parse().ok())
    };
    Some(ProcessIoCounters {
        storage_bytes: [field("read_bytes:")?, field("write_bytes:")?],
        read_write_calls: [field("syscr:")?, field("syscw:")?],
    })
}

/// Refuses volatile paths and existing output. No shared-host cache mutation.
pub fn report_from_env(variable: &str) -> io::Result<(File, Value)> {
    let path = PathBuf::from(std::env::var(variable).map_err(io::Error::other)?);
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::other("missing report parent"))?
        .canonicalize()?;
    let mount = command(
        "findmnt",
        &[
            "-T",
            parent
                .to_str()
                .ok_or_else(|| io::Error::other("non-UTF8 path"))?,
            "-n",
            "-o",
            "SOURCE,FSTYPE,TARGET",
        ],
    )?;
    if parent.starts_with("/tmp")
        || parent.starts_with("/dev/shm")
        || mount
            .split_whitespace()
            .any(|part| matches!(part, "tmpfs" | "ramfs"))
    {
        return Err(io::Error::other(
            "report requires a persistent parent directory",
        ));
    }
    let filename = path
        .file_name()
        .ok_or_else(|| io::Error::other("missing report filename"))?;
    let environment = json!({
        "architecture":std::env::consts::ARCH,
        "timestamp":command("date", &["-u", "+%FT%TZ"] )?,
        "kernel":command("uname", &["-sr"] )?,
        "cpu":command("lscpu", &[] )?,
        "compiler":command("rustc", &["-Vv"] )?,
        "devices":command("lsblk", &["-o", "NAME,TYPE,SIZE,ROTA,MODEL"] )?,
        "mount":mount,
        "cache_state":"CPU resident input; not a cold-I/O benchmark",
        "host_exclusive":false,
        "hardware_counters":"not collected"
    });
    let file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(parent.join(filename))?;
    Ok((file, environment))
}

pub fn write_report(mut file: File, report: &Value) -> io::Result<()> {
    serde_json::to_writer_pretty(&mut file, report)?;
    file.write_all(b"\n")?;
    file.sync_all()
}

pub fn distribution(samples: &[u64]) -> Value {
    assert!(!samples.is_empty());
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let percentile = |percent: usize| sorted[(sorted.len() * percent).div_ceil(100) - 1];
    json!({"samples_ns":samples,"p50_ns":percentile(50),"p95_ns":percentile(95),"p99_ns":percentile(99)})
}

/// Paired bootstrap of mean(new/old - 1), not a claim about independent hosts.
/// Positive means slower. Samples must use the same operation count per pair.
pub fn paired_change_ci95(old: &[u64], new: &[u64]) -> Value {
    assert_eq!(old.len(), new.len());
    assert!(!old.is_empty() && old.iter().all(|value| *value > 0));
    let differences: Vec<_> = old
        .iter()
        .zip(new)
        .map(|(old, new)| *new as f64 / *old as f64 - 1.0)
        .collect();
    let mut seed = 0x752e_ade3_ae79_abc1u64;
    let mut replicates = Vec::with_capacity(2000);
    for _ in 0..2000 {
        let mut sum = 0.0;
        for _ in 0..old.len() {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            sum += differences[seed as usize % old.len()];
        }
        replicates.push(sum / old.len() as f64);
    }
    replicates.sort_by(f64::total_cmp);
    json!({"mean_relative_change":differences.iter().sum::<f64>() / old.len() as f64,
        "lower":replicates[49],"upper":replicates[1949],"replicates":2000})
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn percentiles_and_paired_interval_preserve_direction() {
        assert_eq!(distribution(&[4, 1, 3, 2])["p50_ns"], 2);
        assert_eq!(distribution(&[4, 1, 3, 2])["p95_ns"], 4);
        let interval = paired_change_ci95(&[100; 30], &[50; 30]);
        assert_eq!(interval["lower"], -0.5);
        assert_eq!(interval["upper"], -0.5);
    }

    #[test]
    fn process_io_fields_are_explicit_and_missing_is_not_zero() {
        let text = "rchar: 99\nread_bytes: 4096\nwrite_bytes: 8192\nsyscr: 3\nsyscw: 4\n";
        let counters = parse_io_counters(text).unwrap();
        assert_eq!(counters.storage_bytes, [4096, 8192]);
        assert_eq!(counters.read_write_calls, [3, 4]);
        assert!(parse_io_counters("").is_none());
        assert!(parse_io_counters(&text.replace("syscw: 4", "syscw: unknown")).is_none());
        assert!(
            parse_io_counters(&text.replace("read_bytes: 4096", "unavailable: 4096")).is_none()
        );
    }

    #[test]
    fn io_pressure_parser_is_closed_bounded_and_preserves_full_avg60() {
        let value = IoPressureSnapshot::parse(
            "some avg10=1.25 avg60=2.50 avg300=3.75 total=42\n\
             full avg10=4.25 avg60=5.00 avg300=6.75 total=24\n",
        )
        .unwrap();
        assert_eq!(value.some.total_micros, 42);
        assert_eq!(value.full.avg60, 5.0);
        for invalid in [
            "",
            "some avg10=1 avg60=2 avg300=3 total=4\n",
            "full avg10=1 avg60=2 avg300=3 total=4\nsome avg10=1 avg60=2 avg300=3 total=4\n",
            "some avg10=101 avg60=2 avg300=3 total=4\nfull avg10=1 avg60=2 avg300=3 total=4\n",
            "some avg10=1 avg60=2 avg300=3 total=4 extra=1\nfull avg10=1 avg60=2 avg300=3 total=4\n",
        ] {
            assert!(IoPressureSnapshot::parse(invalid).is_err(), "{invalid}");
        }
        assert!(IoPressureSnapshot::parse(&"x".repeat(4097)).is_err());
    }

    #[test]
    fn schedstat_is_strict_and_checked_delta_is_exact() {
        let before = parse_thread_schedstat("11 22 3\n").unwrap();
        assert_eq!(
            before,
            ThreadSchedstat {
                execution_ns: 11,
                run_delay_ns: 22,
                timeslices: 3,
            }
        );
        for invalid in ["", "1", "1 2", "1 2 3 4", "x 2 3"] {
            assert!(parse_thread_schedstat(invalid).is_err());
        }
        assert_eq!(
            thread_schedstat_delta(
                before,
                ThreadSchedstat {
                    execution_ns: 15,
                    run_delay_ns: 29,
                    timeslices: 5,
                },
            )
            .unwrap(),
            ThreadSchedstat {
                execution_ns: 4,
                run_delay_ns: 7,
                timeslices: 2,
            }
        );
        assert!(
            thread_schedstat_delta(
                before,
                ThreadSchedstat {
                    execution_ns: 10,
                    run_delay_ns: 29,
                    timeslices: 5,
                }
            )
            .is_err()
        );
    }
}
