//! Explicit trusted proof; unbound readers retain full validation.
use super::*;
use crate::{ExpectedMetadataTailIntegrity, MetadataTailReadOptions};

impl SegmentReader {
    pub fn open_source_region_with_cache_and_codecs_metadata_tail_bound(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
        codec_registry: Arc<ColumnCodecRegistry>,
        expected: ExpectedMetadataTailIntegrity,
    ) -> Result<Self> {
        Self::open_source_region_with_cache_and_codecs_metadata_tail_with_options(
            source,
            region,
            limits,
            cache,
            codec_registry,
            Some(expected),
            MetadataTailReadOptions::default(),
        )
    }

    /// Open native metadata with an explicitly priced, source-scoped read policy.
    /// A trusted proof retains deferred validation; no proof performs full
    /// validation. The policy is not retained by later queries or fresh verify.
    pub fn open_source_region_with_cache_and_codecs_metadata_tail_with_options(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
        codec_registry: Arc<ColumnCodecRegistry>,
        expected: Option<ExpectedMetadataTailIntegrity>,
        options: MetadataTailReadOptions,
    ) -> Result<Self> {
        let integrity = if expected.is_some() {
            SegmentIntegrityState::DeferredPayload
        } else {
            SegmentIntegrityState::FullyVerified
        };
        let (parsed, usage) =
            crate::read_scope::with_read_scope(source.as_ref(), cache.read_memory(), |view| {
                crate::metadata_tail::read::parse_with_options(
                    view,
                    region.clone(),
                    &limits,
                    codec_registry.as_ref(),
                    cache.read_memory(),
                    expected.as_ref(),
                    options,
                )
            })?;
        Self::from_parsed(
            source,
            region,
            limits,
            cache,
            codec_registry,
            parsed,
            4,
            integrity,
            usage,
        )
    }
}
