//! Linux process RSS, not a reservation estimate or build-exclusive increment.
use std::io::{self, Read};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessMemory {
    pub rss_bytes: u64,
    pub high_water_bytes: u64,
}

impl ProcessMemory {
    pub fn capture() -> io::Result<Self> {
        let mut text = String::new();
        std::fs::File::open("/proc/self/status")?
            .take(128 * 1024 + 1)
            .read_to_string(&mut text)?;
        Self::parse(&text)
    }

    pub fn parse(text: &str) -> io::Result<Self> {
        if text.len() > 128 * 1024 {
            return Err(invalid());
        }
        let field = |key: &str| {
            let mut matches = text.lines().filter_map(|line| line.strip_prefix(key));
            let mut parts = matches.next().ok_or_else(invalid)?.split_whitespace();
            let value = parts
                .next()
                .ok_or_else(invalid)?
                .parse::<u64>()
                .map_err(|_| invalid())?
                .checked_mul(1024)
                .ok_or_else(invalid)?;
            if matches.next().is_some() || parts.next() != Some("kB") || parts.next().is_some() {
                return Err(invalid());
            }
            Ok(value)
        };
        let value = Self {
            rss_bytes: field("VmRSS:")?,
            high_water_bytes: field("VmHWM:")?,
        };
        if value.rss_bytes == 0 || value.high_water_bytes < value.rss_bytes {
            return Err(invalid());
        }
        Ok(value)
    }
}

fn invalid() -> io::Error {
    io::Error::other("process memory observation is absent, invalid or oversized")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_units_and_high_water_are_exact() {
        assert_eq!(
            ProcessMemory::parse("Name: test\nVmHWM: 12 kB\nVmRSS:\t8 kB\n").unwrap(),
            ProcessMemory {
                rss_bytes: 8192,
                high_water_bytes: 12288
            }
        );
    }

    #[test]
    fn missing_duplicate_units_overflow_and_inconsistent_memory_refuse() {
        for text in [
            "",
            "VmRSS: 1 kB",
            "VmRSS: 1 kB\nVmHWM: 2 kB\nVmRSS: 1 kB",
            "VmRSS: 1 MB\nVmHWM: 2 kB",
            "VmRSS: 1 kB extra\nVmHWM: 2 kB",
            "VmRSS: 18446744073709551615 kB\nVmHWM: 2 kB",
            "VmRSS: 3 kB\nVmHWM: 2 kB",
            "VmRSS: 0 kB\nVmHWM: 2 kB",
        ] {
            assert!(ProcessMemory::parse(text).is_err(), "{text}");
        }
        assert!(ProcessMemory::parse(&"x".repeat(128 * 1024 + 1)).is_err());
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn real_process_memory_is_available_and_nonzero() {
        let value = ProcessMemory::capture().unwrap();
        assert!(value.rss_bytes > 0 && value.high_water_bytes >= value.rss_bytes);
    }
}
