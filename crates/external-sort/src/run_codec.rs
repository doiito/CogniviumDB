use cognivium_common::{Result, StableError};
use cognivium_page_codec::{
    CompressionProbeKey, PageCodecDecoderPool, PageCodecEncoderPool, PageCodecKey, PageCodecRuntime,
};
use serde::{Deserialize, Serialize};

const MAXIMUM_SAVINGS_BPS: u16 = 5_000;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct RunCodecKey {
    pub id: u16,
    pub version: u16,
}

impl RunCodecKey {
    pub const fn new(id: u16, version: u16) -> Self {
        Self { id, version }
    }

    pub const fn raw() -> Self {
        let key = PageCodecKey::raw();
        Self::new(key.id, key.version)
    }

    pub const fn zstd_level1() -> Self {
        let key = PageCodecKey::zstd_level1();
        Self::new(key.id, key.version)
    }

    pub const fn lz4_fast() -> Self {
        let key = PageCodecKey::lz4_fast();
        Self::new(key.id, key.version)
    }

    pub(crate) const fn page_key(self) -> PageCodecKey {
        PageCodecKey::new(self.id, self.version)
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum RunCompression {
    #[default]
    Raw,
    Adaptive {
        codec: RunCodecKey,
        probe: CompressionProbeKey,
        minimum_savings_bps: u16,
    },
}

impl RunCompression {
    pub(crate) fn validate_declaration(self) -> Result<Self> {
        match self {
            Self::Raw => Ok(self),
            Self::Adaptive {
                codec,
                probe,
                minimum_savings_bps,
            } => {
                if codec == RunCodecKey::raw()
                    || codec.id == 0
                    || codec.version == 0
                    || probe.id == 0
                    || probe.version == 0
                    || minimum_savings_bps == 0
                    || minimum_savings_bps > MAXIMUM_SAVINGS_BPS
                {
                    return Err(invalid(
                        "adaptive run codec policy is outside bounded limits",
                    ));
                }
                Ok(self)
            }
        }
    }

    pub fn validate(self, runtime: Option<&PageCodecRuntime>) -> Result<Self> {
        self.validate_declaration()?;
        match self {
            Self::Raw => Ok(self),
            Self::Adaptive { codec, probe, .. } => {
                let runtime = runtime.ok_or_else(|| {
                    invalid("adaptive run compression requires an explicit codec runtime")
                })?;
                runtime.registry().require(codec.page_key())?;
                runtime.compression_probes().require(probe)?;
                Ok(self)
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct ExternalSortCodecStats {
    pub raw_blocks: u64,
    pub compressed_blocks: u64,
    pub raw_decode_blocks: u64,
    pub compressed_decode_blocks: u64,
    pub decoded_bytes: u64,
    pub encoded_bytes: u64,
    pub probe_calls: u64,
    pub probe_rejections: u64,
    pub codec_encode_calls: u64,
    pub codec_encode_failures: u64,
    pub codec_decode_calls: u64,
    pub codec_decode_failures: u64,
    pub compression_accepted: u64,
    pub compression_fallbacks: u64,
    pub encoded_crc_calls: u64,
    pub encoded_crc_bytes: u64,
    pub decoded_crc_calls: u64,
    pub decoded_crc_bytes: u64,
    pub dedicated_blocks: u64,
    pub maximum_decoded_block_bytes: u64,
    pub maximum_encoded_block_bytes: u64,
}

impl ExternalSortCodecStats {
    pub(crate) fn saturating_difference(self, earlier: Self) -> Self {
        Self {
            raw_blocks: self.raw_blocks.saturating_sub(earlier.raw_blocks),
            compressed_blocks: self
                .compressed_blocks
                .saturating_sub(earlier.compressed_blocks),
            raw_decode_blocks: self
                .raw_decode_blocks
                .saturating_sub(earlier.raw_decode_blocks),
            compressed_decode_blocks: self
                .compressed_decode_blocks
                .saturating_sub(earlier.compressed_decode_blocks),
            decoded_bytes: self.decoded_bytes.saturating_sub(earlier.decoded_bytes),
            encoded_bytes: self.encoded_bytes.saturating_sub(earlier.encoded_bytes),
            probe_calls: self.probe_calls.saturating_sub(earlier.probe_calls),
            probe_rejections: self
                .probe_rejections
                .saturating_sub(earlier.probe_rejections),
            codec_encode_calls: self
                .codec_encode_calls
                .saturating_sub(earlier.codec_encode_calls),
            codec_encode_failures: self
                .codec_encode_failures
                .saturating_sub(earlier.codec_encode_failures),
            codec_decode_calls: self
                .codec_decode_calls
                .saturating_sub(earlier.codec_decode_calls),
            codec_decode_failures: self
                .codec_decode_failures
                .saturating_sub(earlier.codec_decode_failures),
            compression_accepted: self
                .compression_accepted
                .saturating_sub(earlier.compression_accepted),
            compression_fallbacks: self
                .compression_fallbacks
                .saturating_sub(earlier.compression_fallbacks),
            encoded_crc_calls: self
                .encoded_crc_calls
                .saturating_sub(earlier.encoded_crc_calls),
            encoded_crc_bytes: self
                .encoded_crc_bytes
                .saturating_sub(earlier.encoded_crc_bytes),
            decoded_crc_calls: self
                .decoded_crc_calls
                .saturating_sub(earlier.decoded_crc_calls),
            decoded_crc_bytes: self
                .decoded_crc_bytes
                .saturating_sub(earlier.decoded_crc_bytes),
            dedicated_blocks: self
                .dedicated_blocks
                .saturating_sub(earlier.dedicated_blocks),
            maximum_decoded_block_bytes: self.maximum_decoded_block_bytes,
            maximum_encoded_block_bytes: self.maximum_encoded_block_bytes,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct EncodedRunBlock {
    codec: RunCodecKey,
    bytes: Vec<u8>,
}

impl EncodedRunBlock {
    pub const fn codec(&self) -> RunCodecKey {
        self.codec
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn into_parts(self) -> (RunCodecKey, Vec<u8>) {
        (self.codec, self.bytes)
    }
}

#[derive(Debug)]
pub struct RunCodecEncoder {
    compression: RunCompression,
    maximum_decoded_bytes: usize,
    runtime: Option<PageCodecRuntime>,
    pool: Option<PageCodecEncoderPool>,
    stats: ExternalSortCodecStats,
}

impl RunCodecEncoder {
    pub fn new(
        compression: RunCompression,
        maximum_decoded_bytes: usize,
        runtime: Option<PageCodecRuntime>,
    ) -> Result<Self> {
        if maximum_decoded_bytes == 0 || maximum_decoded_bytes > isize::MAX as usize {
            return Err(invalid("run codec decoded block limit is invalid"));
        }
        compression.validate(runtime.as_ref())?;
        let pool = match compression {
            RunCompression::Raw => None,
            RunCompression::Adaptive { codec, .. } => {
                let runtime = runtime
                    .as_ref()
                    .expect("adaptive policy validation requires runtime")
                    .clone();
                let mut pool = PageCodecEncoderPool::with_runtime(runtime);
                pool.prepare(codec.page_key(), maximum_decoded_bytes)?;
                Some(pool)
            }
        };
        Ok(Self {
            compression,
            maximum_decoded_bytes,
            runtime,
            pool,
            stats: ExternalSortCodecStats::default(),
        })
    }

    pub fn encode(&mut self, decoded: &[u8]) -> Result<EncodedRunBlock> {
        if decoded.is_empty() || decoded.len() > self.maximum_decoded_bytes {
            return Err(limit(
                "run codec input is empty or exceeds its decoded limit",
            ));
        }
        self.stats.decoded_bytes = checked_add(
            self.stats.decoded_bytes,
            decoded.len(),
            "run codec decoded byte counter overflows",
        )?;
        self.stats.maximum_decoded_block_bytes = self
            .stats
            .maximum_decoded_block_bytes
            .max(decoded.len() as u64);
        match self.compression {
            RunCompression::Raw => self.raw(decoded),
            RunCompression::Adaptive {
                codec,
                probe,
                minimum_savings_bps,
            } => {
                self.stats.probe_calls = increment(self.stats.probe_calls)?;
                let should_attempt = self
                    .runtime
                    .as_ref()
                    .expect("adaptive encoder owns its runtime")
                    .compression_probes()
                    .require(probe)?
                    .should_attempt(decoded);
                if !should_attempt {
                    self.stats.probe_rejections = increment(self.stats.probe_rejections)?;
                    return self.raw(decoded);
                }
                self.stats.codec_encode_calls = increment(self.stats.codec_encode_calls)?;
                let bound = self
                    .runtime
                    .as_ref()
                    .expect("adaptive encoder owns its runtime")
                    .registry()
                    .require(codec.page_key())?
                    .maximum_encoded_bytes(decoded.len())?;
                let encoded = match self
                    .pool
                    .as_mut()
                    .expect("adaptive encoder owns a pool")
                    .encode(codec.page_key(), decoded, self.maximum_decoded_bytes, bound)
                {
                    Ok(encoded) => encoded,
                    Err(error) => {
                        self.stats.codec_encode_failures =
                            increment(self.stats.codec_encode_failures)?;
                        return Err(error);
                    }
                };
                if savings_reached(decoded.len(), encoded.len(), minimum_savings_bps) {
                    self.stats.compression_accepted = increment(self.stats.compression_accepted)?;
                    self.record_output(encoded.len(), true)?;
                    Ok(EncodedRunBlock {
                        codec,
                        bytes: encoded,
                    })
                } else {
                    self.stats.compression_fallbacks = increment(self.stats.compression_fallbacks)?;
                    self.raw(decoded)
                }
            }
        }
    }

    pub const fn stats(&self) -> ExternalSortCodecStats {
        self.stats
    }

    pub(crate) fn record_integrity(
        &mut self,
        codec: RunCodecKey,
        decoded_bytes: usize,
        encoded_bytes: usize,
        dedicated: bool,
    ) -> Result<()> {
        self.stats.encoded_crc_calls = increment(self.stats.encoded_crc_calls)?;
        self.stats.encoded_crc_bytes = checked_add(
            self.stats.encoded_crc_bytes,
            encoded_bytes,
            "run encoded CRC byte counter overflows",
        )?;
        if codec != RunCodecKey::raw() {
            self.stats.decoded_crc_calls = increment(self.stats.decoded_crc_calls)?;
            self.stats.decoded_crc_bytes = checked_add(
                self.stats.decoded_crc_bytes,
                decoded_bytes,
                "run decoded CRC byte counter overflows",
            )?;
        }
        if dedicated {
            self.stats.dedicated_blocks = increment(self.stats.dedicated_blocks)?;
        }
        Ok(())
    }

    fn raw(&mut self, decoded: &[u8]) -> Result<EncodedRunBlock> {
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(decoded.len())
            .map_err(|_| limit("raw run block allocation failed"))?;
        bytes.extend_from_slice(decoded);
        self.record_output(bytes.len(), false)?;
        Ok(EncodedRunBlock {
            codec: RunCodecKey::raw(),
            bytes,
        })
    }

    fn record_output(&mut self, bytes: usize, compressed: bool) -> Result<()> {
        if compressed {
            self.stats.compressed_blocks = increment(self.stats.compressed_blocks)?;
        } else {
            self.stats.raw_blocks = increment(self.stats.raw_blocks)?;
        }
        self.stats.encoded_bytes = checked_add(
            self.stats.encoded_bytes,
            bytes,
            "run codec encoded byte counter overflows",
        )?;
        self.stats.maximum_encoded_block_bytes =
            self.stats.maximum_encoded_block_bytes.max(bytes as u64);
        Ok(())
    }
}

#[derive(Debug)]
pub struct RunCodecDecoder {
    compression: RunCompression,
    maximum_decoded_bytes: usize,
    maximum_expansion_ratio: usize,
    pool: Option<PageCodecDecoderPool>,
    stats: ExternalSortCodecStats,
}

impl RunCodecDecoder {
    pub fn new(
        compression: RunCompression,
        maximum_decoded_bytes: usize,
        maximum_expansion_ratio: usize,
        runtime: Option<PageCodecRuntime>,
    ) -> Result<Self> {
        if maximum_decoded_bytes == 0
            || maximum_decoded_bytes > isize::MAX as usize
            || maximum_expansion_ratio == 0
        {
            return Err(invalid("run codec decoder limits are invalid"));
        }
        compression.validate(runtime.as_ref())?;
        let pool = match compression {
            RunCompression::Raw => None,
            RunCompression::Adaptive { codec, .. } => {
                let mut pool = PageCodecDecoderPool::with_runtime(
                    runtime.expect("adaptive policy validation requires runtime"),
                );
                pool.prepare(codec.page_key(), maximum_decoded_bytes)?;
                Some(pool)
            }
        };
        Ok(Self {
            compression,
            maximum_decoded_bytes,
            maximum_expansion_ratio,
            pool,
            stats: ExternalSortCodecStats::default(),
        })
    }

    pub fn decode(
        &mut self,
        codec: RunCodecKey,
        encoded: &[u8],
        decoded_bytes: usize,
    ) -> Result<Vec<u8>> {
        if encoded.is_empty() || decoded_bytes == 0 || decoded_bytes > self.maximum_decoded_bytes {
            return Err(limit("run codec frame lengths exceed decoder limits"));
        }
        let result = if codec == RunCodecKey::raw() {
            if encoded.len() != decoded_bytes {
                return Err(corrupt("raw run block lengths disagree"));
            }
            let mut decoded = Vec::new();
            decoded
                .try_reserve_exact(decoded_bytes)
                .map_err(|_| limit("raw run block decode allocation failed"))?;
            decoded.extend_from_slice(encoded);
            self.stats.raw_decode_blocks = increment(self.stats.raw_decode_blocks)?;
            decoded
        } else {
            let configured = match self.compression {
                RunCompression::Adaptive { codec, .. } => codec,
                RunCompression::Raw => {
                    return Err(corrupt("compressed run block violates Raw policy"));
                }
            };
            if codec != configured {
                return Err(corrupt("run block codec disagrees with its frozen plan"));
            }
            self.stats.codec_decode_calls = increment(self.stats.codec_decode_calls)?;
            let decoded = match self
                .pool
                .as_mut()
                .expect("adaptive decoder owns a pool")
                .decode(
                    codec.page_key(),
                    encoded,
                    decoded_bytes,
                    self.maximum_decoded_bytes,
                    self.maximum_expansion_ratio,
                ) {
                Ok(decoded) => decoded,
                Err(error) => {
                    self.stats.codec_decode_failures = increment(self.stats.codec_decode_failures)?;
                    return Err(error);
                }
            };
            self.stats.compressed_decode_blocks = increment(self.stats.compressed_decode_blocks)?;
            decoded
        };
        self.stats.decoded_bytes = checked_add(
            self.stats.decoded_bytes,
            result.len(),
            "run codec decoded byte counter overflows",
        )?;
        self.stats.encoded_bytes = checked_add(
            self.stats.encoded_bytes,
            encoded.len(),
            "run codec encoded byte counter overflows",
        )?;
        self.stats.maximum_decoded_block_bytes = self
            .stats
            .maximum_decoded_block_bytes
            .max(result.len() as u64);
        self.stats.maximum_encoded_block_bytes = self
            .stats
            .maximum_encoded_block_bytes
            .max(encoded.len() as u64);
        Ok(result)
    }

    pub const fn stats(&self) -> ExternalSortCodecStats {
        self.stats
    }

    pub(crate) fn record_integrity(
        &mut self,
        codec: RunCodecKey,
        decoded_bytes: usize,
        encoded_bytes: usize,
        dedicated: bool,
    ) -> Result<()> {
        self.stats.encoded_crc_calls = increment(self.stats.encoded_crc_calls)?;
        self.stats.encoded_crc_bytes = checked_add(
            self.stats.encoded_crc_bytes,
            encoded_bytes,
            "run encoded CRC byte counter overflows",
        )?;
        if codec != RunCodecKey::raw() {
            self.stats.decoded_crc_calls = increment(self.stats.decoded_crc_calls)?;
            self.stats.decoded_crc_bytes = checked_add(
                self.stats.decoded_crc_bytes,
                decoded_bytes,
                "run decoded CRC byte counter overflows",
            )?;
        }
        if dedicated {
            self.stats.dedicated_blocks = increment(self.stats.dedicated_blocks)?;
        }
        Ok(())
    }
}

fn savings_reached(decoded: usize, encoded: usize, minimum_savings_bps: u16) -> bool {
    if encoded >= decoded {
        return false;
    }
    let savings = (decoded - encoded) as u128;
    savings * 10_000 >= decoded as u128 * u128::from(minimum_savings_bps)
}

fn checked_add(current: u64, addition: usize, message: &'static str) -> Result<u64> {
    current
        .checked_add(addition as u64)
        .ok_or_else(|| limit(message))
}

fn increment(current: u64) -> Result<u64> {
    current
        .checked_add(1)
        .ok_or_else(|| limit("run codec counter overflows"))
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("EXTERNAL_SORT_CODEC_INVALID", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("EXTERNAL_SORT_CODEC_LIMIT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("EXTERNAL_SORT_CODEC_CORRUPT", message)
}

#[cfg(test)]
mod tests {
    use cognivium_common::SharedMemoryBudget;

    use super::*;

    fn runtime() -> PageCodecRuntime {
        PageCodecRuntime::with_builtins(SharedMemoryBudget::new(64 * 1024 * 1024)).unwrap()
    }

    fn adaptive(codec: RunCodecKey, minimum_savings_bps: u16) -> RunCompression {
        RunCompression::Adaptive {
            codec,
            probe: CompressionProbeKey::sampled_correlation(),
            minimum_savings_bps,
        }
    }

    #[test]
    fn raw_is_exact_and_rejects_wrong_lengths() {
        let input = b"architecture-stable raw block";
        let mut encoder = RunCodecEncoder::new(RunCompression::Raw, 1024, None).unwrap();
        let block = encoder.encode(input).unwrap();
        assert_eq!(block.codec, RunCodecKey::raw());
        assert_eq!(block.bytes, input);
        assert_eq!(encoder.stats().raw_blocks, 1);

        let mut decoder = RunCodecDecoder::new(RunCompression::Raw, 1024, 16, None).unwrap();
        assert_eq!(
            decoder
                .decode(block.codec, &block.bytes, input.len())
                .unwrap(),
            input
        );
        assert!(
            decoder
                .decode(block.codec, &block.bytes, input.len() + 1)
                .is_err()
        );
    }

    #[test]
    fn adaptive_accepts_compressible_and_prescreens_high_entropy_blocks() {
        let runtime = runtime();
        let policy = adaptive(RunCodecKey::lz4_fast(), 1_250);
        let mut encoder = RunCodecEncoder::new(policy, 64 * 1024, Some(runtime.clone())).unwrap();
        let repeated = vec![7_u8; 32 * 1024];
        let compressed = encoder.encode(&repeated).unwrap();
        assert_eq!(compressed.codec, RunCodecKey::lz4_fast());
        assert!(compressed.bytes.len() < repeated.len());

        let mut random = vec![0_u8; 32 * 1024];
        let mut state = 0x9e37_79b9_u32;
        for byte in &mut random {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            *byte = state as u8;
        }
        let raw = encoder.encode(&random).unwrap();
        assert_eq!(raw.codec, RunCodecKey::raw());
        assert_eq!(raw.bytes, random);
        assert_eq!(encoder.stats().compression_accepted, 1);
        assert_eq!(encoder.stats().probe_rejections, 1);

        let mut decoder = RunCodecDecoder::new(policy, 64 * 1024, 1024, Some(runtime)).unwrap();
        assert_eq!(
            decoder
                .decode(compressed.codec, &compressed.bytes, repeated.len(),)
                .unwrap(),
            repeated
        );
    }

    #[test]
    fn policy_and_parented_sessions_fail_before_encoding() {
        let runtime = runtime();
        assert!(
            adaptive(RunCodecKey::raw(), 1_250)
                .validate(Some(&runtime))
                .is_err()
        );
        assert!(
            adaptive(RunCodecKey::lz4_fast(), 0)
                .validate(Some(&runtime))
                .is_err()
        );
        assert!(
            adaptive(RunCodecKey::new(65_000, 1), 1_250)
                .validate(Some(&runtime))
                .is_err()
        );
        assert!(
            adaptive(RunCodecKey::zstd_level1(), 1_250)
                .validate(None)
                .is_err()
        );
        let tiny = PageCodecRuntime::with_builtins(SharedMemoryBudget::new(64)).unwrap();
        assert!(
            RunCodecEncoder::new(
                adaptive(RunCodecKey::zstd_level1(), 1_250),
                64 * 1024,
                Some(tiny),
            )
            .is_err()
        );
    }
}
