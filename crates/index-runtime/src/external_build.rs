use cognivium_common::{Result, StableError};
use cognivium_index_api::{
    ArtifactManifestSeed, ArtifactOpenMode, ArtifactStore, ExternalIndexBuildOutput,
    ExternalIndexBuilder, ExternalPublishedArtifacts, ExternalWorkspaceUsage, IndexBuildMode,
    IndexDeltaSource, IndexDescriptor, IndexProvider, descriptor_digest,
};
use std::time::Instant;

use crate::IndexMemoryRuntime;

/// Provider output coupled to a physical publisher-owned transaction value.
///
/// The runtime deliberately knows nothing about the transaction value. This
/// keeps plan validation, peak-memory admission, provider execution, receipt
/// validation and metrics identical for plaintext and encrypted publishers.
#[derive(Debug)]
pub struct ExternalBuildPublication<T> {
    pub publication: T,
    pub output: ExternalIndexBuildOutput,
    pub workspace: ExternalWorkspaceUsage,
}

impl IndexMemoryRuntime {
    pub fn build_external_and_publish(
        &self,
        provider: &dyn IndexProvider,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        store: &dyn ArtifactStore,
        seed: ArtifactManifestSeed,
        source: &mut dyn IndexDeltaSource,
    ) -> Result<ExternalPublishedArtifacts> {
        let published = self.build_external_with(
            provider,
            descriptor,
            normalized_config,
            seed,
            source,
            |seed, source, plan, builder| {
                let published = store.publish_external(seed, source, plan, builder)?;
                Ok(ExternalBuildPublication {
                    publication: published.manifest,
                    output: published.output,
                    workspace: published.workspace,
                })
            },
        )?;
        Ok(ExternalPublishedArtifacts {
            manifest: published.publication,
            output: published.output,
            workspace: published.workspace,
        })
    }

    /// Runs one External provider build while delegating only physical
    /// publication to the caller. The closure is invoked after every
    /// deterministic binding check and after the provider peak-memory
    /// reservation has succeeded.
    pub fn build_external_with<T>(
        &self,
        provider: &dyn IndexProvider,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        seed: ArtifactManifestSeed,
        source: &mut dyn IndexDeltaSource,
        publish: impl FnOnce(
            ArtifactManifestSeed,
            &mut dyn IndexDeltaSource,
            cognivium_index_api::ExternalBuildPlan,
            Box<dyn ExternalIndexBuilder>,
        ) -> Result<ExternalBuildPublication<T>>,
    ) -> Result<ExternalBuildPublication<T>> {
        let started = Instant::now();
        let mut source = crate::observed_source::ObservedSource::new(source);
        let result = (|| {
            if provider.build_mode() != IndexBuildMode::External
                || provider.artifact_open_mode() != ArtifactOpenMode::VerifiedRange
            {
                return Err(StableError::new(
                    "INDEX_EXTERNAL_BUILD_MODE",
                    "provider external build requires verified range persistence",
                ));
            }
            let expected_descriptor = descriptor_digest(&descriptor)?;
            let source_shape = source.shape().validate()?;
            if seed.provider != descriptor.provider
                || seed.format != descriptor.format
                || seed.key.index_id != descriptor.id
                || seed.key.generation != descriptor.generation
                || seed.descriptor_digest != expected_descriptor
                || seed.config_digest != descriptor.config_digest
                || seed.watermark.base_seq != source_shape.snapshot
                || seed.watermark.delta_seq != source_shape.snapshot
            {
                return Err(StableError::new(
                    "INDEX_EXTERNAL_BUILD_BINDING",
                    "external build seed does not bind its descriptor and source",
                ));
            }
            let projection = source.projection();
            if let Some(projection) = projection {
                projection.validate(source_shape)?;
                if projection.provider != descriptor.provider
                    || projection.config_digest != descriptor.config_digest
                {
                    return Err(StableError::new(
                        "INDEX_EXTERNAL_BUILD_BINDING",
                        "external build projection does not bind its descriptor",
                    ));
                }
            }
            let plan = provider
                .external_build_plan_with_projection(
                    &descriptor,
                    normalized_config,
                    source_shape,
                    projection,
                )?
                .validate(source_shape)?;
            let _reservation = self.reserve(plan.memory)?;
            let builder = provider.create_external(descriptor, normalized_config, plan)?;
            let published = publish(seed, &mut source, plan, builder)?;
            published.output.receipt.validate(source_shape, plan)?;
            published
                .workspace
                .validate(&published.output.receipt)?
                .validate_plan(plan)?;
            Ok(published)
        })();
        self.counters
            .external_build
            .record_source_activity(source.activity);
        match result {
            Ok(published) => {
                self.counters.external_build.record_success(
                    &published.output.receipt,
                    published.workspace,
                    started.elapsed(),
                );
                self.counters
                    .build_admissions
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.counters
                    .external_build_admissions
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(published)
            }
            Err(error) => {
                self.counters
                    .external_build
                    .record_failure(started.elapsed());
                self.counters
                    .external_build_rejections
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Err(error)
            }
        }
    }
}
