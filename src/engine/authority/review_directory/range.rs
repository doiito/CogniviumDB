//! Canonical internal range bounds. A checked cursor is not an issued token or
//! an access grant; the session/authority adapter must bind both separately.
use super::{Bindings, FormatError, KEY_BYTES, Key, PREFIX, Status};
use std::fmt;

const STATUS_CODE_OFFSET: usize = PREFIX.len() + 64 + 2;
const TIME_OFFSET: usize = STATUS_CODE_OFFSET + 2;
const IDENTITY_OFFSET: usize = TIME_OFFSET + 16 + 1;

#[derive(Clone, Copy)]
pub struct KeyRange {
    lower: Key,
    upper: Key,
}

impl KeyRange {
    /// The timestamp filter is inclusive at both ends. The upper storage bound
    /// is exclusive, including when the timestamp and identity are maximal.
    pub fn new(
        tenant: [u8; 32],
        status: Status,
        first_created_at: i64,
        last_created_at: i64,
    ) -> Result<Self, FormatError> {
        if first_created_at > last_created_at {
            return Err(FormatError::Range);
        }
        let bindings = Bindings {
            tenant,
            identity: [0; 32],
        };
        let lower = Key::for_entry(bindings, status, first_created_at);
        let upper = match last_created_at.checked_add(1) {
            Some(next_time) => Key::for_entry(bindings, status, next_time),
            None => {
                // 04 is an internal comparison sentinel after Expired, never
                // an encoded/decoded status. No tenant arithmetic is needed.
                let mut next_status = Key::for_entry(bindings, status, i64::MIN);
                next_status.0[STATUS_CODE_OFFSET] += 1;
                next_status
            }
        };
        Ok(Self { lower, upper })
    }

    pub fn lower_inclusive(&self) -> &str {
        self.lower.as_str()
    }

    pub fn upper_exclusive(&self) -> &str {
        self.upper.as_str()
    }

    /// Accept only a canonical entry key inside this exact range. This method
    /// does not authenticate its provenance, snapshot, or continuation order.
    pub fn validate_after(&self, after: &str) -> Result<(), FormatError> {
        let bytes = after.as_bytes();
        if bytes.len() != KEY_BYTES
            || bytes[..TIME_OFFSET] != self.lower.0[..TIME_OFFSET]
            || bytes[IDENTITY_OFFSET - 1] != b':'
            || !bytes[TIME_OFFSET..IDENTITY_OFFSET - 1]
                .iter()
                .chain(&bytes[IDENTITY_OFFSET..])
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
            || after < self.lower_inclusive()
            || after >= self.upper_exclusive()
        {
            return Err(FormatError::Cursor);
        }
        Ok(())
    }
}

impl fmt::Debug for KeyRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ReviewLocatorRange([REDACTED])")
    }
}

#[cfg(test)]
#[path = "range_tests.rs"]
mod tests;
