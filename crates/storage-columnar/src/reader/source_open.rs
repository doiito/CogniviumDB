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
