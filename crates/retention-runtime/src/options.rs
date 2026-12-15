//! Parent-owned identity-free normalization; no generic JSON interpretation.
use cognivium_common::{Deadline, MemoryReservation, Result};
use cognivium_types::ProviderId;

use crate::{MAX_RETENTION_CONFIG_BYTES, RetentionFactoryRegistry, contract};

pub struct CanonicalRetentionOptions {
    bytes: Vec<u8>,
    _reservation: MemoryReservation,
}

impl std::fmt::Debug for CanonicalRetentionOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CanonicalRetentionOptions")
            .field("bytes", &self.bytes.len())
            .finish()
    }
}

impl CanonicalRetentionOptions {
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

impl RetentionFactoryRegistry {
    pub fn canonicalize_options(
        &self,
        provider: &ProviderId,
        options: &[u8],
        deadline: Deadline,
    ) -> Result<CanonicalRetentionOptions> {
        deadline.check()?;
        if options.is_empty() || options.len() > MAX_RETENTION_CONFIG_BYTES {
            return Err(contract("retention options length is invalid"));
        }
        let factory = self.factory_for(provider)?;
        let reservation = self
            .memory()
            .reserve(2 * MAX_RETENTION_CONFIG_BYTES + 16 * 1024)?;
        let bytes = factory.canonicalize_options(options, deadline)?;
        validate_output(&bytes, bytes.capacity())?;
        deadline.check()?;
        let repeated = factory.canonicalize_options(&bytes, deadline)?;
        validate_output(&repeated, repeated.capacity())?;
        if repeated != bytes || !factory.shares_parent_memory(self.memory()) {
            return Err(contract(
                "retention options normalization or parent identity changed",
            ));
        }
        deadline.check()?;
        Ok(CanonicalRetentionOptions {
            bytes,
            _reservation: reservation,
        })
    }
}

fn validate_output(bytes: &[u8], capacity: usize) -> Result<()> {
    if bytes.is_empty()
        || bytes.len() > MAX_RETENTION_CONFIG_BYTES
        || capacity > MAX_RETENTION_CONFIG_BYTES
    {
        return Err(contract(
            "retention canonical options exceed their prepaid envelope",
        ));
    }
    Ok(())
}
