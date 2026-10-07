//! Static, parent-governed registration identity; no source or artifact I/O.

use cognivium_common::{Deadline, MemoryReservation, Result};
use cognivium_retention_api::RetentionDescriptor;
use cognivium_retention_api::delta::RetentionDeltaLimits;
use cognivium_types::{CommitSeq, Generation, ProviderId};

use crate::{MAX_RETENTION_CONFIG_BYTES, RetentionFactoryRegistry, RetentionOpenRequest, contract};

pub struct RetentionBindRequest<'a> {
    pub provider: &'a ProviderId,
    pub generation: Generation,
    pub base_seq: CommitSeq,
    pub options: &'a [u8],
    pub delta: RetentionDeltaLimits,
    pub deadline: Deadline,
}

impl std::fmt::Debug for RetentionBindRequest<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetentionBindRequest")
            .field("provider", self.provider)
            .field("generation", &self.generation)
            .field("base_seq", &self.base_seq)
            .field("options_bytes", &self.options.len())
            .finish_non_exhaustive()
    }
}

/// Trusted adapter output, validated by the registry before it becomes a bound
/// registration. Private adapter allocations must fit the prepaid metadata cap
/// or own additional reservations from the same parent.
pub struct RetentionConfiguration {
    pub descriptor: RetentionDescriptor,
    pub provider_config: Vec<u8>,
}

impl std::fmt::Debug for RetentionConfiguration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetentionConfiguration")
            .field("descriptor", &self.descriptor)
            .field("config_bytes", &self.provider_config.len())
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct BoundRetentionConfiguration {
    configuration: RetentionConfiguration,
    base_seq: CommitSeq,
    _reservation: MemoryReservation,
}

impl BoundRetentionConfiguration {
    pub fn descriptor(&self) -> &RetentionDescriptor {
        &self.configuration.descriptor
    }

    pub fn provider_config(&self) -> &[u8] {
        &self.configuration.provider_config
    }

    pub fn base_seq(&self) -> CommitSeq {
        self.base_seq
    }
}

impl RetentionFactoryRegistry {
    pub fn bind_configuration(
        &self,
        request: RetentionBindRequest<'_>,
    ) -> Result<BoundRetentionConfiguration> {
        request.deadline.check()?;
        request.delta.validate()?;
        if request.generation.0 == 0
            || request.base_seq.0 == 0
            || request.options.is_empty()
            || request.options.len() > MAX_RETENTION_CONFIG_BYTES
        {
            return Err(contract(
                "retention binding identity or options length is invalid",
            ));
        }
        let factory = self.factory_for(request.provider)?;
        let reservation = self
            .memory()
            .reserve(2 * MAX_RETENTION_CONFIG_BYTES + 16 * 1024)?;
        let configuration = factory.bind_configuration(&request)?;
        request.deadline.check()?;
        if configuration.descriptor.provider != *request.provider
            || configuration.descriptor.generation != request.generation
        {
            return Err(contract(
                "retention binding returned another registration identity",
            ));
        }
        // Reuse the native static parser and all neutral open-plan checks. This
        // does not open an artifact or retain a promise of future peak capacity.
        let prepared = self.prepare_open(RetentionOpenRequest {
            descriptor: &configuration.descriptor,
            provider_config: &configuration.provider_config,
            base_seq: request.base_seq,
            delta: request.delta,
            deadline: request.deadline,
        })?;
        drop(prepared);
        if !factory.shares_parent_memory(self.memory()) {
            return Err(contract("retention binding factory parent memory changed"));
        }
        request.deadline.check()?;
        Ok(BoundRetentionConfiguration {
            configuration,
            base_seq: request.base_seq,
            _reservation: reservation,
        })
    }
}
