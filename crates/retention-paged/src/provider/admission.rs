use cognivium_common::{Digest, Result};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_retention_api::{RetentionCapability, RetentionDescriptor};

use super::config::{PagedRetentionProviderConfig, contract};
use super::memory::{PagedRetentionMemoryPlan, plan_paged_retention_memory};

pub const PAGED_RETENTION_PROVIDER_ID: &str = "retention.paged";

/// Complete CPU/memory admission result computed before opening an artifact.
/// Keeping this separate makes it possible for callers to reject a corrupt
/// catalog record or unavailable extension codec without issuing HDD I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PagedRetentionOpenPlan {
    pub config: PagedRetentionProviderConfig,
    pub memory: PagedRetentionMemoryPlan,
}

pub fn plan_paged_retention_open(
    descriptor: &RetentionDescriptor,
    provider_config: &[u8],
    codecs: &PageCodecRuntime,
) -> Result<PagedRetentionOpenPlan> {
    let config = PagedRetentionProviderConfig::decode_canonical(provider_config)?;
    validate_descriptor_config(descriptor, config, &Digest::blake3(provider_config))?;
    let memory = plan_paged_retention_memory(config, codecs)?;
    Ok(PagedRetentionOpenPlan { config, memory })
}

pub(super) fn validate_descriptor_config(
    descriptor: &RetentionDescriptor,
    config: PagedRetentionProviderConfig,
    config_digest: &Digest,
) -> Result<()> {
    let required = [
        RetentionCapability::DueSchedule,
        RetentionCapability::ArtifactChunkReverseLookup,
        RetentionCapability::ArtifactEvidenceReverseLookup,
        RetentionCapability::EvidenceClaimReverseLookup,
        RetentionCapability::PersistentGeneration,
        RetentionCapability::FullArtifactScrub,
    ];
    if descriptor.provider.as_str() != PAGED_RETENTION_PROVIDER_ID
        || descriptor.format.major != 1
        || descriptor.format.minor != 0
        || descriptor.generation.0 != config.generation.generation()
        || &descriptor.config_digest != config_digest
        || required
            .iter()
            .any(|capability| !descriptor.capabilities.capabilities.contains(capability))
    {
        return Err(contract(
            "paged retention descriptor and canonical configuration disagree",
        ));
    }
    Ok(())
}
