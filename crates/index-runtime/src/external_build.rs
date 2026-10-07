use cognivium_common::{Result, StableError};
use cognivium_index_api::{
    ArtifactManifestSeed, ArtifactOpenMode, ArtifactStore, ExternalPublishedArtifacts,
    IndexBuildMode, IndexDeltaSource, IndexDescriptor, IndexProvider, descriptor_digest,
};
use std::time::Instant;

use crate::IndexMemoryRuntime;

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
            let published = store.publish_external(seed, &mut source, plan, builder)?;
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
