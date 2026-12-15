//! Keep the actual Control allocation within its original serialization cap.
mod length;
use super::EncryptedManifest;
use cognivium_common::{Result, StableError};
pub(super) use length::encoded_len;
use std::io::{self, Write};
use zeroize::Zeroizing;

#[derive(Clone, Copy)]
enum Refusal {
    Limit,
    Allocation,
}

struct Payload {
    bytes: Zeroizing<Vec<u8>>,
    limit: usize,
    refusal: Option<Refusal>,
}

impl Write for Payload {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(required) = self
            .bytes
            .len()
            .checked_add(bytes.len())
            .filter(|n| *n <= self.limit)
        else {
            self.refusal = Some(Refusal::Limit);
            return Err(io::ErrorKind::InvalidData.into());
        };
        if required > self.bytes.capacity() {
            let capacity = required
                .max(self.bytes.capacity().saturating_mul(2).max(128))
                .min(self.limit);
            let additional = capacity - self.bytes.len();
            if self.bytes.try_reserve_exact(additional).is_err() {
                self.refusal = Some(Refusal::Allocation);
                return Err(io::ErrorKind::OutOfMemory.into());
            }
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn encode(model: &EncryptedManifest, limit: usize) -> Result<Vec<u8>> {
    finish(
        model,
        Payload {
            bytes: Zeroizing::new(Vec::new()),
            limit,
            refusal: None,
        },
    )
}

pub(super) fn encode_bounded(
    model: &EncryptedManifest,
    limit: usize,
    capacity: usize,
) -> Result<Vec<u8>> {
    if capacity == 0 || capacity > limit {
        return Err(super::limit(
            "encrypted Storage Control capacity is invalid",
        ));
    }
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(capacity).map_err(|_| {
        StableError::new(
            "MEMORY_ALLOCATION_FAILED",
            "encrypted Storage Control encoding allocation failed",
        )
    })?;
    finish(
        model,
        Payload {
            bytes: Zeroizing::new(bytes),
            limit: capacity,
            refusal: None,
        },
    )
}

fn finish(model: &EncryptedManifest, mut output: Payload) -> Result<Vec<u8>> {
    if serde_json::to_writer(&mut output, model).is_err() {
        return Err(match output.refusal {
            Some(Refusal::Limit) => super::limit("encrypted Storage manifest exceeds byte budget"),
            Some(Refusal::Allocation) => StableError::new(
                "MEMORY_ALLOCATION_FAILED",
                "encrypted Storage Control encoding allocation failed",
            ),
            None => super::corrupt("encrypted Storage manifest encoding failed"),
        });
    }
    // Failed or abandoned plaintext is zeroized; successful ownership moves to
    // the original caller, which already owns its Control work reservation.
    Ok(std::mem::take(&mut *output.bytes))
}
