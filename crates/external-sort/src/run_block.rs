use std::io::Read;

use cognivium_common::{Result, StableError, checksum};
use cognivium_page_codec::PageCodecRuntime;

use crate::{
    ExternalSortCodecStats, RunCodecDecoder, RunCodecEncoder, RunCodecKey, RunCompression,
};

pub const RUN_BLOCK_HEADER_BYTES: usize = 128;
pub const RUN_BLOCK_FORMAT_VERSION: u16 = 1;
const MAGIC: &[u8; 8] = b"CGXBLK02";
const FLAG_DEDICATED: u16 = 1;
const KNOWN_FLAGS: u16 = FLAG_DEDICATED;
const HEADER_CRC_OFFSET: usize = RUN_BLOCK_HEADER_BYTES - 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunBlockDescriptor {
    pub codec: RunCodecKey,
    pub record_count: u32,
    pub decoded_bytes: u64,
    pub encoded_bytes: u64,
    pub first_key_digest: [u8; 32],
    pub last_key_digest: [u8; 32],
    pub dedicated: bool,
}

#[derive(Debug)]
pub(crate) struct EncodedRunPayload {
    descriptor: RunBlockDescriptor,
    encoded: Vec<u8>,
    encoded_crc: u32,
    decoded_crc: u32,
}

impl RunBlockDescriptor {
    pub fn frame_bytes(self) -> Result<u64> {
        (RUN_BLOCK_HEADER_BYTES as u64)
            .checked_add(self.encoded_bytes)
            .ok_or_else(|| corrupt("run block frame length overflows"))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct EncodedRunFrame {
    descriptor: RunBlockDescriptor,
    bytes: Vec<u8>,
}

impl EncodedRunFrame {
    pub const fn descriptor(&self) -> RunBlockDescriptor {
        self.descriptor
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct DecodedRunFrame {
    descriptor: RunBlockDescriptor,
    bytes: Vec<u8>,
}

impl DecodedRunFrame {
    pub const fn descriptor(&self) -> RunBlockDescriptor {
        self.descriptor
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

#[derive(Debug)]
pub struct RunBlockEncoder {
    codec: RunCodecEncoder,
}

impl RunBlockEncoder {
    pub fn new(
        compression: RunCompression,
        maximum_decoded_bytes: usize,
        runtime: Option<PageCodecRuntime>,
    ) -> Result<Self> {
        Ok(Self {
            codec: RunCodecEncoder::new(compression, maximum_decoded_bytes, runtime)?,
        })
    }

    pub fn encode(
        &mut self,
        decoded: &[u8],
        record_count: u32,
        first_key: &[u8],
        last_key: &[u8],
        dedicated: bool,
    ) -> Result<EncodedRunFrame> {
        if decoded.is_empty()
            || record_count == 0
            || first_key.is_empty()
            || first_key > last_key
            || (dedicated && record_count != 1)
        {
            return Err(invalid("run block declaration is invalid"));
        }
        let encoded = self.codec.encode(decoded)?;
        let descriptor = RunBlockDescriptor {
            codec: encoded.codec(),
            record_count,
            decoded_bytes: to_u64(decoded.len())?,
            encoded_bytes: to_u64(encoded.bytes().len())?,
            first_key_digest: *blake3::hash(first_key).as_bytes(),
            last_key_digest: *blake3::hash(last_key).as_bytes(),
            dedicated,
        };
        let decoded_crc = checksum::hash(decoded);
        let encoded_crc = if descriptor.codec == RunCodecKey::raw() {
            decoded_crc
        } else {
            checksum::hash(encoded.bytes())
        };
        let header = encode_header(descriptor, encoded_crc, decoded_crc)?;
        let frame_bytes = usize::try_from(descriptor.frame_bytes()?)
            .map_err(|_| limit("run block frame exceeds address space"))?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(frame_bytes)
            .map_err(|_| limit("run block frame allocation failed"))?;
        bytes.extend_from_slice(&header);
        bytes.extend_from_slice(encoded.bytes());
        self.codec.record_integrity(
            descriptor.codec,
            decoded.len(),
            encoded.bytes().len(),
            dedicated,
        )?;
        Ok(EncodedRunFrame { descriptor, bytes })
    }

    pub const fn stats(&self) -> ExternalSortCodecStats {
        self.codec.stats()
    }
}

#[derive(Debug)]
pub struct RunBlockDecoder {
    codec: RunCodecDecoder,
    maximum_decoded_bytes: usize,
    maximum_encoded_bytes: usize,
}

impl RunBlockDecoder {
    pub fn new(
        compression: RunCompression,
        maximum_decoded_bytes: usize,
        maximum_encoded_bytes: usize,
        maximum_expansion_ratio: usize,
        runtime: Option<PageCodecRuntime>,
    ) -> Result<Self> {
        if maximum_encoded_bytes == 0 || maximum_encoded_bytes > isize::MAX as usize {
            return Err(invalid("run block encoded limit is invalid"));
        }
        Ok(Self {
            codec: RunCodecDecoder::new(
                compression,
                maximum_decoded_bytes,
                maximum_expansion_ratio,
                runtime,
            )?,
            maximum_decoded_bytes,
            maximum_encoded_bytes,
        })
    }

    pub fn read(
        &mut self,
        reader: &mut impl Read,
        remaining_body_bytes: u64,
    ) -> Result<DecodedRunFrame> {
        self.read_inner(reader, remaining_body_bytes, None)
    }

    fn read_inner(
        &mut self,
        reader: &mut impl Read,
        remaining_body_bytes: u64,
        digest: Option<&mut blake3::Hasher>,
    ) -> Result<DecodedRunFrame> {
        let payload = Self::read_encoded(
            reader,
            remaining_body_bytes,
            self.maximum_decoded_bytes,
            self.maximum_encoded_bytes,
            digest,
        )?;
        self.decode_encoded(payload)
    }

    pub(crate) fn read_encoded(
        reader: &mut impl Read,
        remaining_body_bytes: u64,
        maximum_decoded_bytes: usize,
        maximum_encoded_bytes: usize,
        mut digest: Option<&mut blake3::Hasher>,
    ) -> Result<EncodedRunPayload> {
        if remaining_body_bytes < RUN_BLOCK_HEADER_BYTES as u64 {
            return Err(corrupt("run body ends before a complete block header"));
        }
        let mut header = [0_u8; RUN_BLOCK_HEADER_BYTES];
        reader.read_exact(&mut header).map_err(io_error)?;
        if let Some(digest) = digest.as_mut() {
            digest.update(&header);
        }
        let (descriptor, encoded_crc, decoded_crc) = decode_header(
            &header,
            maximum_decoded_bytes,
            maximum_encoded_bytes,
            remaining_body_bytes,
        )?;
        let encoded_len = usize::try_from(descriptor.encoded_bytes)
            .map_err(|_| corrupt("run block encoded length exceeds address space"))?;
        let mut encoded = Vec::new();
        encoded
            .try_reserve_exact(encoded_len)
            .map_err(|_| limit("run block payload allocation failed"))?;
        encoded.resize(encoded_len, 0);
        reader.read_exact(&mut encoded).map_err(io_error)?;
        if let Some(digest) = digest.as_mut() {
            digest.update(&encoded);
        }
        if checksum::hash(&encoded) != encoded_crc {
            return Err(corrupt("run block encoded CRC is invalid"));
        }
        Ok(EncodedRunPayload {
            descriptor,
            encoded,
            encoded_crc,
            decoded_crc,
        })
    }

    pub(crate) fn decode_encoded(&mut self, payload: EncodedRunPayload) -> Result<DecodedRunFrame> {
        let EncodedRunPayload {
            descriptor,
            encoded,
            encoded_crc,
            decoded_crc,
        } = payload;
        let decoded_len = usize::try_from(descriptor.decoded_bytes)
            .map_err(|_| corrupt("run block decoded length exceeds address space"))?;
        let decoded = self.codec.decode(descriptor.codec, &encoded, decoded_len)?;
        if descriptor.codec == RunCodecKey::raw() {
            if encoded_crc != decoded_crc {
                return Err(corrupt("raw run block CRC declarations disagree"));
            }
        } else if checksum::hash(&decoded) != decoded_crc {
            return Err(corrupt("run block decoded CRC is invalid"));
        }
        self.codec.record_integrity(
            descriptor.codec,
            decoded.len(),
            encoded.len(),
            descriptor.dedicated,
        )?;
        Ok(DecodedRunFrame {
            descriptor,
            bytes: decoded,
        })
    }

    pub const fn stats(&self) -> ExternalSortCodecStats {
        self.codec.stats()
    }
}

fn encode_header(
    descriptor: RunBlockDescriptor,
    encoded_crc: u32,
    decoded_crc: u32,
) -> Result<[u8; RUN_BLOCK_HEADER_BYTES]> {
    if descriptor.record_count == 0
        || descriptor.decoded_bytes == 0
        || descriptor.encoded_bytes == 0
        || (descriptor.dedicated && descriptor.record_count != 1)
    {
        return Err(invalid("run block descriptor is invalid"));
    }
    let mut bytes = [0_u8; RUN_BLOCK_HEADER_BYTES];
    bytes[..8].copy_from_slice(MAGIC);
    bytes[8..10].copy_from_slice(&RUN_BLOCK_FORMAT_VERSION.to_le_bytes());
    let flags = if descriptor.dedicated {
        FLAG_DEDICATED
    } else {
        0
    };
    bytes[10..12].copy_from_slice(&flags.to_le_bytes());
    bytes[12..14].copy_from_slice(&descriptor.codec.id.to_le_bytes());
    bytes[14..16].copy_from_slice(&descriptor.codec.version.to_le_bytes());
    bytes[16..20].copy_from_slice(&descriptor.record_count.to_le_bytes());
    bytes[24..32].copy_from_slice(&descriptor.decoded_bytes.to_le_bytes());
    bytes[32..40].copy_from_slice(&descriptor.encoded_bytes.to_le_bytes());
    bytes[40..44].copy_from_slice(&encoded_crc.to_le_bytes());
    bytes[44..48].copy_from_slice(&decoded_crc.to_le_bytes());
    bytes[48..80].copy_from_slice(&descriptor.first_key_digest);
    bytes[80..112].copy_from_slice(&descriptor.last_key_digest);
    let header_crc = checksum::hash(&bytes[..HEADER_CRC_OFFSET]);
    bytes[HEADER_CRC_OFFSET..].copy_from_slice(&header_crc.to_le_bytes());
    Ok(bytes)
}

fn decode_header(
    bytes: &[u8; RUN_BLOCK_HEADER_BYTES],
    maximum_decoded_bytes: usize,
    maximum_encoded_bytes: usize,
    remaining_body_bytes: u64,
) -> Result<(RunBlockDescriptor, u32, u32)> {
    let flags = u16_at(bytes, 10)?;
    if &bytes[..8] != MAGIC
        || u16_at(bytes, 8)? != RUN_BLOCK_FORMAT_VERSION
        || flags & !KNOWN_FLAGS != 0
        || bytes[20..24] != [0; 4]
        || bytes[112..HEADER_CRC_OFFSET] != [0; 12]
        || checksum::hash(&bytes[..HEADER_CRC_OFFSET]) != u32_at(bytes, HEADER_CRC_OFFSET)?
    {
        return Err(corrupt(
            "run block header identity, flags or CRC is invalid",
        ));
    }
    let descriptor = RunBlockDescriptor {
        codec: RunCodecKey::new(u16_at(bytes, 12)?, u16_at(bytes, 14)?),
        record_count: u32_at(bytes, 16)?,
        decoded_bytes: u64_at(bytes, 24)?,
        encoded_bytes: u64_at(bytes, 32)?,
        first_key_digest: array_at(bytes, 48)?,
        last_key_digest: array_at(bytes, 80)?,
        dedicated: flags & FLAG_DEDICATED != 0,
    };
    if descriptor.codec.id == 0
        || descriptor.codec.version == 0
        || descriptor.record_count == 0
        || descriptor.decoded_bytes == 0
        || descriptor.encoded_bytes == 0
        || descriptor.decoded_bytes > maximum_decoded_bytes as u64
        || descriptor.encoded_bytes > maximum_encoded_bytes as u64
        || descriptor.frame_bytes()? > remaining_body_bytes
        || (descriptor.dedicated && descriptor.record_count != 1)
    {
        return Err(corrupt("run block counts or lengths exceed frozen limits"));
    }
    Ok((descriptor, u32_at(bytes, 40)?, u32_at(bytes, 44)?))
}

fn u16_at(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(array_at(bytes, offset)?))
}

fn u32_at(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(array_at(bytes, offset)?))
}

fn u64_at(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(array_at(bytes, offset)?))
}

fn array_at<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    bytes
        .get(offset..offset + N)
        .ok_or_else(|| corrupt("run block integer or digest is truncated"))?
        .try_into()
        .map_err(|_| corrupt("run block field has the wrong width"))
}

fn to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("run block length exceeds u64"))
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("EXTERNAL_SORT_BLOCK_INVALID", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("EXTERNAL_SORT_BLOCK_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("EXTERNAL_SORT_BLOCK_LIMIT", message)
}

fn io_error(error: std::io::Error) -> StableError {
    let mut error = StableError::new("EXTERNAL_SORT_BLOCK_IO", error.to_string());
    error.retryable = true;
    error
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use cognivium_common::SharedMemoryBudget;
    use cognivium_page_codec::CompressionProbeKey;

    use super::*;

    fn runtime() -> PageCodecRuntime {
        PageCodecRuntime::with_builtins(SharedMemoryBudget::new(64 * 1024 * 1024)).unwrap()
    }

    fn adaptive(codec: RunCodecKey) -> RunCompression {
        RunCompression::Adaptive {
            codec,
            probe: CompressionProbeKey::sampled_correlation(),
            minimum_savings_bps: 1_250,
        }
    }

    #[test]
    fn raw_frame_is_deterministic_single_crc_and_round_trips() {
        let decoded = b"record bytes with stable framing";
        let mut encoder = RunBlockEncoder::new(RunCompression::Raw, 1024, None).unwrap();
        let frame = encoder.encode(decoded, 2, b"a", b"z", false).unwrap();
        assert_eq!(frame.bytes().len(), RUN_BLOCK_HEADER_BYTES + decoded.len());
        assert_eq!(
            blake3::hash(frame.bytes()).to_hex().to_string(),
            "31c97992d672fea0361a46144a5d40b4038784028a39e5155e43c25cabd1f34e"
        );
        assert_eq!(encoder.stats().encoded_crc_calls, 1);
        assert_eq!(encoder.stats().decoded_crc_calls, 0);

        let mut decoder = RunBlockDecoder::new(RunCompression::Raw, 1024, 1024, 16, None).unwrap();
        let mut cursor = Cursor::new(frame.bytes());
        let actual = decoder
            .read(&mut cursor, frame.bytes().len() as u64)
            .unwrap();
        assert_eq!(actual.bytes(), decoded);
        assert_eq!(actual.descriptor(), frame.descriptor());
        assert_eq!(decoder.stats().encoded_crc_calls, 1);
        assert_eq!(decoder.stats().decoded_crc_calls, 0);
    }

    #[test]
    fn compressed_frame_has_two_crc_domains_and_dedicated_contract() {
        let runtime = runtime();
        let decoded = vec![42_u8; 32 * 1024];
        let policy = adaptive(RunCodecKey::zstd_level1());
        let mut encoder =
            RunBlockEncoder::new(policy, decoded.len(), Some(runtime.clone())).unwrap();
        let frame = encoder.encode(&decoded, 1, b"only", b"only", true).unwrap();
        assert_eq!(frame.descriptor().codec, RunCodecKey::zstd_level1());
        assert!(frame.descriptor().encoded_bytes < frame.descriptor().decoded_bytes);
        assert_eq!(encoder.stats().encoded_crc_calls, 1);
        assert_eq!(encoder.stats().decoded_crc_calls, 1);
        assert_eq!(encoder.stats().dedicated_blocks, 1);

        let mut decoder = RunBlockDecoder::new(
            policy,
            decoded.len(),
            decoded.len() * 2,
            1 << 20,
            Some(runtime),
        )
        .unwrap();
        let mut cursor = Cursor::new(frame.bytes());
        assert_eq!(
            decoder
                .read(&mut cursor, frame.bytes().len() as u64)
                .unwrap()
                .bytes(),
            decoded
        );
        assert_eq!(decoder.stats().decoded_crc_calls, 1);
    }

    #[test]
    fn every_header_payload_and_bound_violation_fails_closed() {
        let decoded = b"bounded raw corruption oracle";
        let mut encoder = RunBlockEncoder::new(RunCompression::Raw, 1024, None).unwrap();
        let valid = encoder
            .encode(decoded, 1, b"key", b"key", false)
            .unwrap()
            .into_bytes();
        for offset in [0, 8, 10, 12, 16, 24, 32, 40, 48, 80, 112, 127, 128] {
            let mut damaged = valid.clone();
            damaged[offset] ^= 0x5a;
            let mut decoder =
                RunBlockDecoder::new(RunCompression::Raw, 1024, 1024, 16, None).unwrap();
            assert!(
                decoder
                    .read(&mut Cursor::new(damaged), valid.len() as u64)
                    .is_err()
            );
        }
        for limit in [0, valid.len() as u64 - 1] {
            let mut decoder =
                RunBlockDecoder::new(RunCompression::Raw, 1024, 1024, 16, None).unwrap();
            assert!(decoder.read(&mut Cursor::new(&valid), limit).is_err());
        }
        let mut decoder =
            RunBlockDecoder::new(RunCompression::Raw, decoded.len() - 1, 1024, 16, None).unwrap();
        assert!(
            decoder
                .read(&mut Cursor::new(&valid), valid.len() as u64)
                .is_err()
        );
    }
}
