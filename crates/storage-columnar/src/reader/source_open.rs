//! Parse through a temporary view; retain only the original source afterwards.
use super::*;

#[derive(Debug)]
pub(super) struct PreparedSourceOpen {
    parsed: crate::codec::ParsedSegment,
    pub format_major: u16,
    integrity: SegmentIntegrityState,
    usage: format_v3::DeferredParseUsage,
}

impl SegmentReader {
    /// Full V3 verification for a freshly written, embedded segment. The observer
    /// receives bytes in file order. Discard its state if the open fails.
    #[doc(hidden)]
    pub fn open_v3_observed(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
        codecs: Arc<ColumnCodecRegistry>,
        observe: &mut dyn FnMut(&[u8]),
    ) -> Result<Self> {
        validate_source_region(source.as_ref(), &region).map_err(columnar_source_error)?;
        let memory = cache.read_memory();
        let parsed = crate::read_scope::with_read_scope(source.as_ref(), memory, |view| {
            format_v3::parse_source_observed(
                view,
                region.clone(),
                &limits,
                &codecs,
                memory,
                observe,
            )
        })?;
        Self::from_parsed(
            source,
            region,
            limits,
            cache,
            codecs,
            parsed,
            3,
            SegmentIntegrityState::FullyVerified,
            format_v3::DeferredParseUsage::default(),
        )
    }

    pub(super) fn prepare_source_open(
        source: &dyn ByteSource,
        region: &Range<u64>,
        limits: &ColumnarLimits,
        codecs: &ColumnCodecRegistry,
        memory: &crate::read_memory::ReadMemoryPool,
        expected: Option<&ExpectedSegmentIntegrity>,
    ) -> Result<PreparedSourceOpen> {
        crate::read_scope::with_read_scope(source, memory, |view| {
            let format_major = Self::source_format_major(view, region, memory)?;
            if format_major == 3
                && let Some(expected) = expected
            {
                let (parsed, usage) = format_v3::parse_source_deferred(
                    view,
                    region.clone(),
                    limits,
                    codecs,
                    memory,
                    expected,
                )?;
                return Ok(PreparedSourceOpen {
                    parsed,
                    format_major,
                    integrity: SegmentIntegrityState::DeferredPayload,
                    usage,
                });
            }
            let parsed = Self::parse_selected_format(
                view,
                region.clone(),
                limits,
                codecs,
                memory,
                format_major,
            )?;
            Ok(PreparedSourceOpen {
                parsed,
                format_major,
                integrity: SegmentIntegrityState::FullyVerified,
                usage: format_v3::DeferredParseUsage::default(),
            })
        })
    }

    pub(super) fn from_source_open(
        source: Arc<dyn ByteSource>,
        region: Range<u64>,
        limits: ColumnarLimits,
        cache: RowGroupCachePool,
        codecs: Arc<ColumnCodecRegistry>,
        opened: PreparedSourceOpen,
    ) -> Result<Self> {
        Self::from_parsed(
            source,
            region,
            limits,
            cache,
            codecs,
            opened.parsed,
            opened.format_major,
            opened.integrity,
            opened.usage,
        )
    }
}
