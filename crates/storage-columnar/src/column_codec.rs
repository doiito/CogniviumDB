use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use crate::typed::{TypedPredicateRegistry, TypedProjectionRegistry};
use cognivium_common::{Result, StableError};
use cognivium_membership::{FilterAlgorithm, FilterRegistry};
use cognivium_page_codec::{
    CompressionProbe, CompressionProbeRegistry, PageCodec, PageCodecRegistry, PageCodecRuntime,
};

pub const CODEC_DICTIONARY: u16 = 1;
pub const CODEC_U32: u16 = 2;
pub const CODEC_DELTA_VARINT: u16 = 3;
pub const CODEC_RLE: u16 = 4;
pub const CODEC_BITMAP: u16 = 5;
pub const CODEC_U64_OFFSETS: u16 = 6;
pub const CODEC_PAGED_BYTES: u16 = 7;
pub const CODEC_MEMBERSHIP: u16 = 8;
pub const CODEC_TYPED_PROJECTION_PACK: u16 = 9;
pub const CODEC_TYPED_STATISTICS: u16 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnCodecCapability {
    Dictionary,
    FixedWidth,
    DeltaInteger,
    RunLength,
    Bitmap,
    Offset,
    PagedBytes,
    Extension,
}

pub trait ColumnCodec: Debug + Send + Sync {
    fn id(&self) -> u16;

    fn version(&self) -> u16;

    fn capability(&self) -> ColumnCodecCapability;

    fn validate_parameters(&self, parameters: &[u8]) -> Result<()>;
}

#[derive(Debug, Clone)]
pub struct ColumnCodecRegistry {
    codecs: BTreeMap<u16, Arc<dyn ColumnCodec>>,
    filters: FilterRegistry,
    page_codecs: PageCodecRuntime,
    typed_projections: TypedProjectionRegistry,
    typed_predicates: TypedPredicateRegistry,
}

impl Default for ColumnCodecRegistry {
    fn default() -> Self {
        Self {
            codecs: BTreeMap::new(),
            filters: FilterRegistry::default(),
            page_codecs: PageCodecRuntime::isolated(Arc::new(PageCodecRegistry::new())),
            typed_projections: TypedProjectionRegistry::new(),
            typed_predicates: TypedPredicateRegistry::new(),
        }
    }
}

impl ColumnCodecRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_builtins() -> Self {
        Self::with_builtins_and_page_codecs(PageCodecRuntime::isolated_with_builtins())
    }

    pub fn with_builtins_and_page_codecs(page_codecs: PageCodecRuntime) -> Self {
        let mut registry = Self {
            page_codecs,
            ..Self::new()
        };
        registry.filters = FilterRegistry::with_builtins();
        registry.typed_predicates = TypedPredicateRegistry::with_builtins();
        for (id, capability) in [
            (CODEC_DICTIONARY, ColumnCodecCapability::Dictionary),
            (CODEC_U32, ColumnCodecCapability::FixedWidth),
            (CODEC_DELTA_VARINT, ColumnCodecCapability::DeltaInteger),
            (CODEC_RLE, ColumnCodecCapability::RunLength),
            (CODEC_BITMAP, ColumnCodecCapability::Bitmap),
            (CODEC_U64_OFFSETS, ColumnCodecCapability::Offset),
            (CODEC_PAGED_BYTES, ColumnCodecCapability::PagedBytes),
            (CODEC_MEMBERSHIP, ColumnCodecCapability::Extension),
            (
                CODEC_TYPED_PROJECTION_PACK,
                ColumnCodecCapability::Extension,
            ),
            (CODEC_TYPED_STATISTICS, ColumnCodecCapability::Extension),
        ] {
            registry
                .register(Arc::new(BuiltinCodec { id, capability }))
                .expect("built-in column codec IDs are unique and non-zero");
        }
        registry
    }

    pub fn register_filter(&mut self, algorithm: Arc<dyn FilterAlgorithm>) -> Result<()> {
        self.filters.register(algorithm)
    }

    pub fn filters(&self) -> &FilterRegistry {
        &self.filters
    }

    pub fn register_page_codec(&mut self, codec: Arc<dyn PageCodec>) -> Result<()> {
        self.page_codecs.register(codec)
    }

    pub fn register_compression_probe(&mut self, probe: Arc<dyn CompressionProbe>) -> Result<()> {
        self.page_codecs.register_compression_probe(probe)
    }

    pub fn compression_probes(&self) -> &CompressionProbeRegistry {
        self.page_codecs.compression_probes()
    }

    pub fn page_codecs(&self) -> &PageCodecRegistry {
        self.page_codecs.registry()
    }

    pub fn page_codec_runtime(&self) -> &PageCodecRuntime {
        &self.page_codecs
    }

    pub fn typed_projections(&self) -> &TypedProjectionRegistry {
        &self.typed_projections
    }

    pub fn typed_projections_mut(&mut self) -> &mut TypedProjectionRegistry {
        &mut self.typed_projections
    }

    /// Clones the codec runtime while disabling optional typed projections.
    ///
    /// Authority, page, filter, compression and predicate codecs are retained.
    /// This is used when persistent metadata cannot prove that a file's typed
    /// projection contract matches the current runtime.
    pub fn without_typed_projections(&self) -> Self {
        Self {
            codecs: self.codecs.clone(),
            filters: self.filters.clone(),
            page_codecs: self.page_codecs.clone(),
            typed_projections: TypedProjectionRegistry::new(),
            typed_predicates: self.typed_predicates.clone(),
        }
    }

    pub fn typed_predicates(&self) -> &TypedPredicateRegistry {
        &self.typed_predicates
    }

    pub fn typed_predicates_mut(&mut self) -> &mut TypedPredicateRegistry {
        &mut self.typed_predicates
    }

    pub fn register(&mut self, codec: Arc<dyn ColumnCodec>) -> Result<()> {
        if codec.id() == 0 || codec.version() == 0 {
            return Err(invalid("column codec ID and version must be non-zero"));
        }
        codec.validate_parameters(&[])?;
        if self.codecs.contains_key(&codec.id()) {
            return Err(invalid("column codec ID is already registered"));
        }
        self.codecs.insert(codec.id(), codec);
        Ok(())
    }

    pub fn codec(&self, id: u16) -> Option<&Arc<dyn ColumnCodec>> {
        self.codecs.get(&id)
    }

    pub(crate) fn require(
        &self,
        id: u16,
        expected: ColumnCodecCapability,
    ) -> Result<&dyn ColumnCodec> {
        let codec = self.codecs.get(&id).ok_or_else(|| {
            StableError::new(
                "INCOMPATIBLE_FORMAT",
                format!("required column codec {id} is not registered"),
            )
        })?;
        if codec.capability() != expected {
            return Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                format!("column codec {id} has an incompatible capability"),
            ));
        }
        codec.validate_parameters(&[])?;
        Ok(codec.as_ref())
    }
}

#[derive(Debug)]
struct BuiltinCodec {
    id: u16,
    capability: ColumnCodecCapability,
}

impl ColumnCodec for BuiltinCodec {
    fn id(&self) -> u16 {
        self.id
    }

    fn version(&self) -> u16 {
        1
    }

    fn capability(&self) -> ColumnCodecCapability {
        self.capability
    }

    fn validate_parameters(&self, parameters: &[u8]) -> Result<()> {
        if parameters.is_empty() {
            Ok(())
        } else {
            Err(invalid("built-in column codec parameters must be empty"))
        }
    }
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_COLUMN_CODEC", message)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use cognivium_page_codec::{
        CompressionProbe, CompressionProbeKey, FIRST_EXTENSION_CODEC_ID, FIRST_EXTENSION_PROBE_ID,
        PageCodecDecoder, PageCodecEncoder, PageCodecKey,
    };
    use cognivium_types::{CommitSeq, ResourceId};

    use super::*;
    use crate::{
        ColumnarLimits, PayloadCompression, PhysicalRow, RowOperation, SegmentReader,
        SortedSegmentEncoder,
    };

    #[derive(Debug)]
    struct ExtensionCodec;

    #[derive(Debug)]
    struct RejectingCompressionProbe;

    impl CompressionProbe for RejectingCompressionProbe {
        fn key(&self) -> CompressionProbeKey {
            CompressionProbeKey::new(FIRST_EXTENSION_PROBE_ID, 1)
        }

        fn name(&self) -> &'static str {
            "rejecting_test_probe"
        }

        fn should_attempt(&self, _: &[u8]) -> bool {
            false
        }
    }

    impl ColumnCodec for ExtensionCodec {
        fn id(&self) -> u16 {
            1024
        }

        fn version(&self) -> u16 {
            1
        }

        fn capability(&self) -> ColumnCodecCapability {
            ColumnCodecCapability::Extension
        }

        fn validate_parameters(&self, parameters: &[u8]) -> Result<()> {
            if parameters.is_empty() {
                Ok(())
            } else {
                Err(invalid("extension parameters are invalid"))
            }
        }
    }

    #[test]
    fn registry_rejects_duplicates_and_preserves_dynamic_dispatch() {
        let mut registry = ColumnCodecRegistry::with_builtins();
        registry.register(Arc::new(ExtensionCodec)).unwrap();
        assert_eq!(
            registry.codec(1024).unwrap().capability(),
            ColumnCodecCapability::Extension
        );
        assert_eq!(
            registry
                .register(Arc::new(ExtensionCodec))
                .unwrap_err()
                .code,
            "INVALID_COLUMN_CODEC"
        );
        assert_eq!(
            registry
                .require(CODEC_PAGED_BYTES, ColumnCodecCapability::Dictionary)
                .unwrap_err()
                .code,
            "INCOMPATIBLE_FORMAT"
        );
    }

    #[test]
    fn extension_compression_probe_dispatches_and_unknown_fails_before_writer_creation() {
        let probe_key = CompressionProbeKey::new(FIRST_EXTENSION_PROBE_ID, 1);
        let mut registry = ColumnCodecRegistry::with_builtins();
        registry
            .register_compression_probe(Arc::new(RejectingCompressionProbe))
            .unwrap();
        let registry = Arc::new(registry);
        let limits = ColumnarLimits {
            row_group_rows: 1,
            payload_page_bytes: 4 * 1024,
            payload_compression: PayloadCompression::AdaptiveZstdLevel1,
            payload_compression_probe: probe_key,
            ..ColumnarLimits::default()
        };
        let expected = PhysicalRow {
            resource_id: ResourceId::parse("extension-compression-probe").unwrap(),
            commit_seq: CommitSeq(1),
            type_url: "probe.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![0x5a; 4 * 1024],
        };
        let mut encoder = SortedSegmentEncoder::new_with_codecs(limits.clone(), registry).unwrap();
        encoder.push(expected.clone()).unwrap();
        let (bytes, stats) = encoder.finish().unwrap();
        assert_eq!(stats.payload_codec.compression_probe_calls, 1);
        assert_eq!(stats.payload_codec.compression_prescreen_rejected_pages, 1);
        assert_eq!(stats.payload_codec.compression_attempts, 0);
        assert_eq!(stats.payload_codec.codec_encode.calls, 0);
        assert_eq!(
            SegmentReader::open(bytes, limits)
                .unwrap()
                .all_rows()
                .unwrap(),
            vec![expected]
        );

        let missing = ColumnarLimits {
            payload_compression: PayloadCompression::AdaptiveZstdLevel1,
            payload_compression_probe: CompressionProbeKey::new(FIRST_EXTENSION_PROBE_ID + 1, 1),
            ..ColumnarLimits::default()
        };
        assert_eq!(
            SortedSegmentEncoder::new(missing).unwrap_err().code,
            "INCOMPATIBLE_FORMAT"
        );
    }

    #[derive(Debug)]
    struct RepeatedByteCodec;

    #[derive(Debug)]
    struct RepeatedByteSession;

    impl PageCodec for RepeatedByteCodec {
        fn key(&self) -> PageCodecKey {
            PageCodecKey::new(FIRST_EXTENSION_CODEC_ID, 7)
        }

        fn name(&self) -> &'static str {
            "repeated_byte_test"
        }

        fn maximum_encoded_bytes(&self, decoded_bytes: usize) -> Result<usize> {
            Ok(decoded_bytes.min(1))
        }

        fn encoder_session_memory_bound(&self, _: usize) -> Result<usize> {
            Ok(64)
        }

        fn decoder_session_memory_bound(&self, _: usize) -> Result<usize> {
            Ok(64)
        }

        fn encoder(&self) -> Result<Box<dyn PageCodecEncoder>> {
            Ok(Box::new(RepeatedByteSession))
        }

        fn decoder(&self) -> Result<Box<dyn PageCodecDecoder>> {
            Ok(Box::new(RepeatedByteSession))
        }
    }

    impl PageCodecEncoder for RepeatedByteSession {
        fn encode_into(&mut self, decoded: &[u8], encoded: &mut Vec<u8>) -> Result<()> {
            let Some(first) = decoded.first().copied() else {
                return Ok(());
            };
            if decoded.iter().all(|byte| *byte == first) {
                encoded.push(first);
                Ok(())
            } else {
                Err(StableError::new(
                    "PAGE_CODEC_FAILURE",
                    "test codec only accepts repeated bytes",
                ))
            }
        }

        fn retained_memory_bytes(&mut self) -> usize {
            64
        }
    }

    impl PageCodecDecoder for RepeatedByteSession {
        fn decode_into(
            &mut self,
            encoded: &[u8],
            decoded_bytes: usize,
            decoded: &mut Vec<u8>,
        ) -> Result<()> {
            if decoded_bytes == 0 && encoded.is_empty() {
                return Ok(());
            }
            if encoded.len() != 1 {
                return Err(StableError::new(
                    "PAGE_CODEC_FAILURE",
                    "test codec payload is not canonical",
                ));
            }
            decoded.resize(decoded_bytes, encoded[0]);
            Ok(())
        }

        fn retained_memory_bytes(&mut self) -> usize {
            64
        }
    }

    #[test]
    fn extension_page_codec_round_trips_eager_and_lazy_and_is_required_on_open() {
        let key = PageCodecKey::new(FIRST_EXTENSION_CODEC_ID, 7);
        let mut registry = ColumnCodecRegistry::with_builtins();
        registry
            .register_page_codec(Arc::new(RepeatedByteCodec))
            .unwrap();
        let registry = Arc::new(registry);
        let limits = ColumnarLimits {
            row_group_rows: 1,
            payload_page_bytes: 4 * 1024,
            payload_compression: PayloadCompression::adaptive(key.id, key.version),
            max_page_expansion_ratio: 4_096,
            ..ColumnarLimits::default()
        };
        let expected = PhysicalRow {
            resource_id: ResourceId::parse("extension-page-codec").unwrap(),
            commit_seq: CommitSeq(1),
            type_url: "codec.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![0x5a; 4 * 1024],
        };
        let mut encoder = SortedSegmentEncoder::with_sink_at_and_codecs(
            Cursor::new(Vec::new()),
            0,
            limits.clone(),
            Arc::clone(&registry),
        )
        .unwrap();
        encoder.push(expected.clone()).unwrap();
        let (sink, stats) = encoder.finish_into().unwrap();
        let bytes = sink.into_inner();
        assert_eq!(stats.payload_codec.compression_attempts, 1);
        assert_eq!(stats.payload_codec.compression_accepted_pages, 1);
        assert_eq!(stats.payload_codec.compressed_pages, 1);
        assert_eq!(stats.payload_codec.codec_encode.calls, 1);
        assert_eq!(stats.payload_codec.codec_encode.input_bytes, 4 * 1024);
        assert_eq!(stats.payload_codec.codec_encode.output_bytes, 1);
        assert_eq!(stats.payload_codec.encoded_crc_bytes, 1);
        assert_eq!(stats.payload_codec.decoded_crc_bytes, 4 * 1024);
        assert!(stats.payload_codec.invariants_hold());

        assert_eq!(
            SegmentReader::open(bytes.clone(), limits.clone())
                .unwrap_err()
                .code,
            "INCOMPATIBLE_FORMAT"
        );
        let reader = SegmentReader::open_with_codec_registry(bytes, limits, registry).unwrap();
        assert_eq!(reader.payload_codec_usage().compressed_pages, 1);
        assert_eq!(reader.all_rows().unwrap(), vec![expected.clone()]);
        assert_eq!(reader.payload_codec_usage().compressed_pages, 2);
        let lazy = reader.lazy_cursor().next_row().unwrap().unwrap();
        assert_eq!(lazy.materialize().unwrap(), expected);
        let usage = reader.payload_codec_usage();
        assert_eq!(usage.compressed_pages, 3);
        assert_eq!(usage.codec_decode.calls, 3);
        assert_eq!(usage.decoded_crc_calls, 3);
        assert!(usage.invariants_hold());
    }
}
