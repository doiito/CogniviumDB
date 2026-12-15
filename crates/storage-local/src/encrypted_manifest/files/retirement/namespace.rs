//! A reserved name identifies a candidate; only authenticated debt grants authority.
use super::*;
use crate::encrypted_manifest::retired::RetirementRecord;
mod index;
#[cfg(test)]
pub(super) mod test_clock;
pub(in crate::encrypted_manifest::files) use index::RetiredNamespace;
pub(in crate::encrypted_manifest::files) const QUARANTINE_PREFIX_BYTES: usize = 30;

pub(in crate::encrypted_manifest::files) fn quarantine_name(record: &RetirementRecord) -> String {
    let mut name = String::with_capacity(QUARANTINE_PREFIX_BYTES + record.name.len());
    write_quarantine_name(&mut name, record).expect("validated quarantine name capacity");
    name
}

pub(in crate::encrypted_manifest::files) fn write_quarantine_name(
    output: &mut String,
    record: &RetirementRecord,
) -> Result<()> {
    write_quarantine_parts(output, record.retired_generation, &record.name)
}

fn write_quarantine_parts(output: &mut String, generation: u64, original: &str) -> Result<()> {
    use std::fmt::Write as _;
    let required = original
        .len()
        .checked_add(QUARANTINE_PREFIX_BYTES)
        .ok_or_else(limit)?;
    if output.capacity() < required {
        return Err(limit());
    }
    output.clear();
    write!(output, ".retired-{:020}-{}", generation, original)
        .expect("writing a validated retirement name to String cannot fail");
    Ok(())
}

pub(in crate::encrypted_manifest::files) fn quarantine_parts(name: &str) -> Option<(u64, &str)> {
    let body = name.strip_prefix(".retired-")?;
    let generation = body.get(..20)?;
    let original = body.get(20..)?.strip_prefix('-')?;
    if !generation.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let generation = generation
        .parse()
        .ok()
        .filter(|generation| *generation > 0)?;
    Some((generation, original))
}

pub(in crate::encrypted_manifest::files) fn is_quarantine_name(name: &str) -> bool {
    quarantine_parts(name).is_some_and(|(_, original)| {
        super::super::reclaim::recognized_name(original, &[])
            && (original.starts_with("BASE-") || original.starts_with("RUN-"))
    })
}

pub(super) fn unix_millis() -> Result<u64> {
    #[cfg(test)]
    let now = test_clock::now().unwrap_or_else(std::time::SystemTime::now);
    #[cfg(not(test))]
    let now = std::time::SystemTime::now();
    now.duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .filter(|millis| *millis > 0)
        .ok_or_else(|| StableError::new("STORAGE_CLOCK", "retirement clock is unavailable"))
}

pub(super) fn expired(started: u64, now: u64, grace_seconds: u64) -> bool {
    now.checked_sub(started)
        .is_some_and(|elapsed| elapsed / 1000 >= grace_seconds)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_quarantine_buffer_reuses_allocation_and_refuses_one_short() {
        let original = "RUN-00000000000000000002-9999.cvdelta.enc";
        let required = QUARANTINE_PREFIX_BYTES + original.len();
        let mut short = String::with_capacity(required - 1);
        short.push_str("sentinel");
        let pointer = short.as_ptr();
        assert!(write_quarantine_parts(&mut short, u64::MAX, original).is_err());
        assert_eq!(short, "sentinel");
        assert_eq!(short.as_ptr(), pointer);
        assert_eq!(short.capacity(), required - 1);
        let mut exact = String::with_capacity(required);
        let pointer = exact.as_ptr();
        for (generation, prefix) in [
            (1, ".retired-00000000000000000001-"),
            (u64::MAX, ".retired-18446744073709551615-"),
        ] {
            write_quarantine_parts(&mut exact, generation, original).unwrap();
            assert_eq!(exact.len(), required);
            assert!(exact.starts_with(prefix) && exact.ends_with(original));
            assert_eq!(exact.as_ptr(), pointer);
            assert_eq!(exact.capacity(), required);
        }
    }
}
