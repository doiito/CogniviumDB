//! Bounded Linux `/proc` sampling for process-level production gates.

use std::{fs, io, path::PathBuf};

use serde::{Deserialize, Serialize};

const MAXIMUM_PROC_FILE_BYTES: u64 = 128 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessResourceSnapshot {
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

impl ProcessResourceSnapshot {
    #[cfg(target_os = "linux")]
    pub fn capture(pid: u32) -> io::Result<Self> {
        let root = PathBuf::from(format!("/proc/{pid}"));
        let status = bounded_read(root.join("status"), MAXIMUM_PROC_FILE_BYTES)?;
        let stat = bounded_read(root.join("stat"), MAXIMUM_PROC_FILE_BYTES)?;
        let process_io = bounded_read(root.join("io"), MAXIMUM_PROC_FILE_BYTES)?;
        let (cpu_ticks, start_ticks) = parse_stat(&stat)?;
        let file_descriptors = fs::read_dir(root.join("fd"))?
            .map(|entry| entry.map(|_| ()))
            .collect::<io::Result<Vec<_>>>()?
            .len();
        Ok(Self {
            pid,
            start_ticks,
            rss_bytes: status_kib(&status, "VmRSS:")?,
            high_water_bytes: status_kib(&status, "VmHWM:")?,
            file_descriptors: u64::try_from(file_descriptors).map_err(io::Error::other)?,
            threads: status_unsigned(&status, "Threads:")?,
            cpu_ticks,
            read_bytes: named_unsigned(&process_io, "read_bytes:")?,
            write_bytes: named_unsigned(&process_io, "write_bytes:")?,
        })
    }

    #[cfg(not(target_os = "linux"))]
    pub fn capture(_pid: u32) -> io::Result<Self> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "process resource sampling requires Linux procfs",
        ))
    }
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
    #[cfg(target_os = "linux")]
    fn captures_current_process_without_sentinel_zeros() {
        let snapshot = ProcessResourceSnapshot::capture(std::process::id()).unwrap();
        assert_eq!(snapshot.pid, std::process::id());
        assert!(snapshot.start_ticks > 0);
        assert!(snapshot.rss_bytes > 0);
        assert!(snapshot.high_water_bytes >= snapshot.rss_bytes);
        assert!(snapshot.file_descriptors > 0);
        assert!(snapshot.threads > 0);
    }
}
