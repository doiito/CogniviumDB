use std::io::Read;

use crate::TlsError;
use crate::error::{boundary, configuration};

const OPEN_FILE_RESERVE: usize = 256;
const MAXIMUM_LIMITS_BYTES: u64 = 64 * 1024;
const HARD_MAXIMUM_CONNECTIONS: usize = 4_096;

#[cfg(target_os = "linux")]
pub(crate) fn validate_open_file_capacity(maximum_connections: usize) -> Result<(), TlsError> {
    if maximum_connections > connection_capacity()? {
        return Err(boundary(
            "process open-file soft limit is too small for TLS connections",
        ));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(crate) fn connection_capacity() -> Result<usize, TlsError> {
    let mut bytes = Vec::new();
    std::fs::File::open("/proc/self/limits")
        .map_err(|_| configuration("cannot read the process open-file limit"))?
        .take(MAXIMUM_LIMITS_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| configuration("cannot read the process open-file limit"))?;
    if bytes.len() as u64 > MAXIMUM_LIMITS_BYTES {
        return Err(boundary("process limits data exceeds its boundary"));
    }
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| configuration("process limits data is not UTF-8"))?;
    capacity_from_soft_limit(parse_open_file_soft_limit(text)?)
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn validate_open_file_capacity(_maximum_connections: usize) -> Result<(), TlsError> {
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub(crate) const fn connection_capacity() -> Result<usize, TlsError> {
    Ok(HARD_MAXIMUM_CONNECTIONS)
}

fn capacity_from_soft_limit(soft_limit: Option<usize>) -> Result<usize, TlsError> {
    soft_limit.map_or(Ok(HARD_MAXIMUM_CONNECTIONS), |limit| {
        limit
            .checked_sub(OPEN_FILE_RESERVE)
            .map(|capacity| capacity.min(HARD_MAXIMUM_CONNECTIONS))
            .filter(|capacity| *capacity > 0)
            .ok_or_else(|| boundary("process open-file soft limit cannot preserve the FD reserve"))
    })
}

fn parse_open_file_soft_limit(input: &str) -> Result<Option<usize>, TlsError> {
    let mut result = None;
    let mut found = false;
    for line in input.lines() {
        let Some(columns) = line.strip_prefix("Max open files") else {
            continue;
        };
        if found {
            return Err(configuration("process open-file limit is duplicated"));
        }
        found = true;
        let mut columns = columns.split_ascii_whitespace();
        let soft = columns
            .next()
            .ok_or_else(|| configuration("process open-file soft limit is missing"))?;
        let _hard = columns
            .next()
            .ok_or_else(|| configuration("process open-file hard limit is missing"))?;
        let units = columns
            .next()
            .ok_or_else(|| configuration("process open-file limit units are missing"))?;
        if units != "files" || columns.next().is_some() {
            return Err(configuration("process open-file limit row is invalid"));
        }
        if soft == "unlimited" {
            result = Some(None);
        } else {
            result = Some(Some(soft.parse().map_err(|_| {
                configuration("process open-file soft limit is invalid")
            })?));
        }
    }
    result.ok_or_else(|| configuration("process open-file limit is missing"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_finite_and_unlimited_linux_limits() {
        assert_eq!(
            parse_open_file_soft_limit(
                "Max open files            1024                 4096                 files\n"
            )
            .unwrap(),
            Some(1024)
        );
        assert_eq!(
            parse_open_file_soft_limit(
                "Max open files            unlimited            unlimited            files\n"
            )
            .unwrap(),
            None
        );
    }

    #[test]
    fn rejects_missing_duplicate_and_malformed_rows() {
        assert!(parse_open_file_soft_limit("Max cpu time  unlimited unlimited seconds\n").is_err());
        assert!(
            parse_open_file_soft_limit(
                "Max open files 1024 4096 files\nMax open files 1024 4096 files\n"
            )
            .is_err()
        );
        assert!(parse_open_file_soft_limit("Max open files nope 4096 files\n").is_err());
        assert!(parse_open_file_soft_limit("Max open files 1024 4096 bytes\n").is_err());
    }

    #[test]
    fn enforces_the_reserved_descriptor_budget() {
        assert!(capacity_from_soft_limit(Some(256)).is_err());
        assert_eq!(capacity_from_soft_limit(Some(768)).unwrap(), 512);
        assert_eq!(capacity_from_soft_limit(Some(65_535)).unwrap(), 4_096);
        assert_eq!(capacity_from_soft_limit(None).unwrap(), 4_096);
    }
}
