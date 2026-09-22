use std::collections::BTreeSet;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError};
use cognivium_graph_analytics_api::GraphAnalyticsKernel;
use cognivium_graph_analytics_native::NativeGraphAnalytics;
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::{
    ArtifactOpenMode, ArtifactRangeSnapshot, CapabilitySet, ConsistencyCapability,
    ExternalBuildPlan, ExternalBuildProfiler, ExternalBuildProjection, ExternalBuildSourceShape,
    ExternalIndexBuilder, FormatVersion, IndexBuildMode, IndexBuilder, IndexDescriptor,
    IndexProvider, MutableIndex, QueryCapability,
};
use cognivium_types::{Domain, ProviderId};
use serde::{Deserialize, Serialize};

use crate::config::{AnalyticsConfig, validate as validate_analytics};
use crate::external::{
    GraphAnalyticsProfiler, PagedExternalBuilder, build_plan, build_profiled_plan,
};
use crate::model::validation_request;

pub const PAGED_GRAPH_ANALYTICS_PROVIDER: &str = "builtin.graph.analytics.paged";

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct PagedAnalyticsConfig {
    pub(crate) analytics: AnalyticsConfig,
    pub(crate) external: ExternalPolicy,
    pub(crate) layout: PagedLayout,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct ExternalPolicy {
    pub(crate) run_memory_bytes: u64,
    pub(crate) fan_in: u16,
    pub(crate) maximum_runs: u32,
    pub(crate) maximum_merge_passes: u16,
    pub(crate) maximum_scratch_bytes: u64,
    pub(crate) maximum_final_bytes: u64,
}

impl Default for ExternalPolicy {
    fn default() -> Self {
        Self {
            run_memory_bytes: 32 * 1024 * 1024,
            fan_in: 16,
            maximum_runs: 4_096,
            maximum_merge_passes: 32,
            maximum_scratch_bytes: 4 * 1024 * 1024 * 1024 * 1024,
            maximum_final_bytes: 2 * 1024 * 1024 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct PagedLayout {
    pub(crate) extent_bytes: u32,
    pub(crate) maximum_extent_bytes: u32,
    pub(crate) maximum_root_bytes: u32,
}

impl Default for PagedLayout {
    fn default() -> Self {
        Self {
            extent_bytes: 256 * 1024,
            maximum_extent_bytes: 4 * 1024 * 1024,
            maximum_root_bytes: 8 * 1024 * 1024,
        }
    }
}

pub(crate) fn parse_paged(bytes: &[u8]) -> Result<(PagedAnalyticsConfig, Vec<u8>, Digest)> {
    let config: PagedAnalyticsConfig = serde_json::from_slice(bytes)
        .map_err(|error| StableError::new("INVALID_INDEX_CONFIG", error.to_string()))?;
    validate_paged(&config)?;
    let canonical = serde_json::to_vec(&config)
        .map_err(|error| StableError::new("INVALID_INDEX_CONFIG", error.to_string()))?;
    let digest = Digest::blake3(&canonical);
    Ok((config, canonical, digest))
}

fn validate_paged(config: &PagedAnalyticsConfig) -> Result<()> {
    validate_analytics(&config.analytics)?;
    let external = config.external;
    let layout = config.layout;
    let page = config.analytics.page_bytes;
    if !(4 * 1024 * 1024..=1024 * 1024 * 1024).contains(&external.run_memory_bytes)
        || !(2..=256).contains(&external.fan_in)
        || !(1..=65_536).contains(&external.maximum_runs)
        || !(1..=32).contains(&external.maximum_merge_passes)
        || external.maximum_scratch_bytes < external.run_memory_bytes
        || external.maximum_scratch_bytes > 16 * 1024 * 1024 * 1024 * 1024
        || external.maximum_final_bytes < 1024 * 1024
        || external.maximum_final_bytes > 16 * 1024 * 1024 * 1024 * 1024
        || !(32 * 1024..=64 * 1024).contains(&page)
        || !page.is_power_of_two()
        || !(256 * 1024..=4 * 1024 * 1024).contains(&layout.extent_bytes)
        || !(layout.extent_bytes..=4 * 1024 * 1024).contains(&layout.maximum_extent_bytes)
        || !layout.extent_bytes.is_multiple_of(page)
        || !layout.maximum_extent_bytes.is_multiple_of(page)
        || !(64 * 1024..=64 * 1024 * 1024).contains(&layout.maximum_root_bytes)
    {
        return Err(StableError::new(
            "INVALID_INDEX_CONFIG",
            "paged analytics external or HDD layout limits are invalid",
        ));
    }
    Ok(())
}

/// Format-v2 graph analytics provider. It is intentionally a separate
/// identity so persisted v1 generations retain their eager-open semantics.
#[derive(Debug)]
pub struct PagedGraphAnalyticsIndexProvider {
    id: ProviderId,
    kernel: Arc<dyn GraphAnalyticsKernel>,
}

impl Default for PagedGraphAnalyticsIndexProvider {
    fn default() -> Self {
        Self::new(ProviderId::parse(PAGED_GRAPH_ANALYTICS_PROVIDER).expect("static provider ID"))
    }
}

impl PagedGraphAnalyticsIndexProvider {
    pub fn new(id: ProviderId) -> Self {
        Self {
            id,
            kernel: Arc::new(NativeGraphAnalytics::new()),
        }
    }

    pub fn with_kernel(id: ProviderId, kernel: Arc<dyn GraphAnalyticsKernel>) -> Self {
        Self { id, kernel }
    }

    pub fn normalize_config(&self, config: &[u8]) -> Result<Vec<u8>> {
        parse_paged(config).map(|(_, canonical, _)| canonical)
    }

    fn validated(
        &self,
        descriptor: &IndexDescriptor,
        bytes: &[u8],
    ) -> Result<(PagedAnalyticsConfig, Vec<u8>)> {
        if descriptor.provider != self.id || descriptor.domain != Domain::Node {
            return Err(StableError::new(
                "PROVIDER_MISMATCH",
                "descriptor does not match paged graph analytics provider",
            ));
        }
        if descriptor.format != self.preferred_format()
            || descriptor.capabilities != self.capabilities()
        {
            return Err(StableError::new(
                "UNSUPPORTED_INDEX_FORMAT",
                "paged graph analytics descriptor format or capabilities differ",
            ));
        }
        let (config, canonical, digest) = parse_paged(bytes)?;
        if digest != descriptor.config_digest {
            return Err(StableError::new(
                "CONFIG_DIGEST_MISMATCH",
                "paged analytics config does not match descriptor digest",
            ));
        }
        for job in &config.analytics.jobs {
            self.kernel.validate(&validation_request(job))?;
        }
        Ok((config, canonical))
    }
}

impl IndexProvider for PagedGraphAnalyticsIndexProvider {
    fn provider_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet {
            queries: BTreeSet::from([QueryCapability::GraphAnalytics]),
            consistency: ConsistencyCapability::EventuallyConsistent,
            supports_pre_filter: true,
            supports_delete: true,
        }
    }

    fn preferred_format(&self) -> FormatVersion {
        FormatVersion { major: 2, minor: 0 }
    }

    fn build_mode(&self) -> IndexBuildMode {
        IndexBuildMode::External
    }

    fn artifact_open_mode(&self) -> ArtifactOpenMode {
        ArtifactOpenMode::VerifiedRange
    }

    fn validate(&self, config: &[u8]) -> Result<Digest> {
        let (config, _, digest) = parse_paged(config)?;
        for job in &config.analytics.jobs {
            self.kernel.validate(&validation_request(job))?;
        }
        Ok(digest)
    }

    fn create(
        &self,
        _descriptor: IndexDescriptor,
        _normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>> {
        Err(StableError::new(
            "UNSUPPORTED_BUFFERED_BUILD",
            "paged graph analytics requires the governed external build path",
        ))
    }

    fn external_build_plan(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        source: ExternalBuildSourceShape,
    ) -> Result<ExternalBuildPlan> {
        let (config, canonical) = self.validated(descriptor, normalized_config)?;
        build_plan(&config, &canonical, source)
    }

    fn create_external_profiler(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Option<Box<dyn ExternalBuildProfiler>>> {
        let (config, _) = self.validated(descriptor, normalized_config)?;
        Ok(Some(Box::new(GraphAnalyticsProfiler::new(
            descriptor.provider.clone(),
            descriptor.config_digest.clone(),
            config.analytics,
        ))))
    }

    fn external_build_plan_with_projection(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        source: ExternalBuildSourceShape,
        projection: Option<&ExternalBuildProjection>,
    ) -> Result<ExternalBuildPlan> {
        let (config, canonical) = self.validated(descriptor, normalized_config)?;
        match projection {
            Some(projection) => build_profiled_plan(
                &config,
                &canonical,
                source,
                projection,
                &descriptor.provider,
                &descriptor.config_digest,
            ),
            None => build_plan(&config, &canonical, source),
        }
    }

    fn create_external(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        plan: ExternalBuildPlan,
    ) -> Result<Box<dyn ExternalIndexBuilder>> {
        let (config, canonical) = self.validated(&descriptor, normalized_config)?;
        Ok(Box::new(PagedExternalBuilder::new(
            descriptor, config, &canonical, plan,
        )))
    }

    fn open_range_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        artifact: &ArtifactRangeSnapshot,
    ) -> Result<IndexMemoryEstimate> {
        let (config, canonical) = self.validated(descriptor, normalized_config)?;
        crate::range::index::open_memory(descriptor, &config, &canonical, artifact)
    }

    fn open_range(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        artifact: ArtifactRangeSnapshot,
    ) -> Result<Box<dyn MutableIndex>> {
        let (config, canonical) = self.validated(&descriptor, normalized_config)?;
        Ok(Box::new(crate::range::index::open_index(
            descriptor, config, &canonical, artifact,
        )?))
    }
}

#[cfg(test)]
mod tests {
    use cognivium_index_api::IndexProvider;

    use super::*;

    #[test]
    fn config_is_canonical_strict_and_hdd_bounded() {
        let provider = PagedGraphAnalyticsIndexProvider::default();
        let first = provider.normalize_config(b"{}").unwrap();
        let second = provider.normalize_config(&first).unwrap();
        assert_eq!(first, second);
        assert_eq!(provider.validate(&first).unwrap(), Digest::blake3(&first));
        assert!(provider.normalize_config(br#"{"unknown":true}"#).is_err());
        assert!(
            provider
                .normalize_config(br#"{"analytics":{"page_bytes":131072}}"#)
                .is_err()
        );
        assert!(
            provider
                .normalize_config(br#"{"layout":{"extent_bytes":262145}}"#)
                .is_err()
        );
    }

    #[test]
    fn v2_identity_does_not_change_v1_canonical_digest() {
        let (_, v1, v1_digest) = crate::config::parse(b"{}").unwrap();
        let (_, v1_again, digest_again) = crate::config::parse(&v1).unwrap();
        assert_eq!(v1, v1_again);
        assert_eq!(v1_digest, digest_again);

        let provider = PagedGraphAnalyticsIndexProvider::default();
        let v2 = provider.normalize_config(b"{}").unwrap();
        assert_ne!(v1, v2);
        assert_eq!(
            provider.preferred_format(),
            FormatVersion { major: 2, minor: 0 }
        );
        assert_eq!(provider.build_mode(), IndexBuildMode::External);
        assert_eq!(
            provider.artifact_open_mode(),
            ArtifactOpenMode::VerifiedRange
        );
    }
}
