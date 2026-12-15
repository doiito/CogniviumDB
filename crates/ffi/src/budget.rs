use std::sync::atomic::{AtomicUsize, Ordering};
use zeroize::Zeroizing;

use crate::failure::Failure;
use crate::types::MAX_INFLIGHT_INPUT_BYTES;

static INFLIGHT_BYTES: AtomicUsize = AtomicUsize::new(0);

pub(crate) struct OwnedInput {
    bytes: Zeroizing<Vec<u8>>,
    _permit: InputPermit,
}

impl std::fmt::Debug for OwnedInput {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OwnedInput")
            .field("bytes", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

impl OwnedInput {
    pub fn copy_from(input: &[u8]) -> Result<Self, Failure> {
        let permit = InputPermit::acquire(input.len())?;
        Ok(Self {
            bytes: Zeroizing::new(input.to_vec()),
            _permit: permit,
        })
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.bytes
    }
}

#[derive(Debug)]
struct InputPermit {
    bytes: usize,
}

impl InputPermit {
    fn acquire(bytes: usize) -> Result<Self, Failure> {
        let mut current = INFLIGHT_BYTES.load(Ordering::Acquire);
        loop {
            let next = current.checked_add(bytes).ok_or_else(|| {
                Failure::exhausted("FFI in-flight input byte accounting overflowed")
            })?;
            if next > MAX_INFLIGHT_INPUT_BYTES {
                return Err(Failure::exhausted(format!(
                    "FFI in-flight inputs exceed {MAX_INFLIGHT_INPUT_BYTES} bytes"
                )));
            }
            match INFLIGHT_BYTES.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(Self { bytes }),
                Err(observed) => current = observed,
            }
        }
    }
}

impl Drop for InputPermit {
    fn drop(&mut self) {
        let previous = INFLIGHT_BYTES.fetch_sub(self.bytes, Ordering::AcqRel);
        debug_assert!(previous >= self.bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copied_input_and_global_hard_limit_are_enforced() {
        let input = OwnedInput::copy_from(b"bounded").unwrap();
        assert_eq!(input.as_slice(), b"bounded");
        drop(input);
        assert_eq!(
            InputPermit::acquire(MAX_INFLIGHT_INPUT_BYTES + 1)
                .unwrap_err()
                .status,
            crate::Status::ResourceExhausted
        );
    }
}
