use cognivium_common::{Result, StableError};

use crate::registry::{PageCodec, PageCodecDecoder, PageCodecEncoder, PageCodecKey, invalid};

#[derive(Debug)]
pub(crate) struct RawCodec;

#[derive(Debug)]
struct RawSession;

impl PageCodec for RawCodec {
    fn key(&self) -> PageCodecKey {
        PageCodecKey::raw()
    }

    fn name(&self) -> &'static str {
        "raw"
    }

    fn maximum_encoded_bytes(&self, decoded_bytes: usize) -> Result<usize> {
        Ok(decoded_bytes)
    }

    fn encoder_session_memory_bound(&self, _: usize) -> Result<usize> {
        Ok(64)
    }

    fn decoder_session_memory_bound(&self, _: usize) -> Result<usize> {
        Ok(64)
    }

    fn encoder(&self) -> Result<Box<dyn PageCodecEncoder>> {
        Ok(Box::new(RawSession))
    }

    fn decoder(&self) -> Result<Box<dyn PageCodecDecoder>> {
        Ok(Box::new(RawSession))
    }
}

impl PageCodecEncoder for RawSession {
    fn encode_into(&mut self, decoded: &[u8], encoded: &mut Vec<u8>) -> Result<()> {
        encoded.extend_from_slice(decoded);
        Ok(())
    }

    fn retained_memory_bytes(&mut self) -> usize {
        64
    }
}

impl PageCodecDecoder for RawSession {
    fn decode_into(
        &mut self,
        encoded: &[u8],
        decoded_bytes: usize,
        decoded: &mut Vec<u8>,
    ) -> Result<()> {
        if encoded.len() != decoded_bytes {
            return Err(invalid("raw page lengths disagree"));
        }
        decoded.extend_from_slice(encoded);
        Ok(())
    }

    fn retained_memory_bytes(&mut self) -> usize {
        64
    }
}

#[derive(Debug)]
pub(crate) struct ZstdLevel1Codec;

struct ZstdEncoder(zstd::bulk::Compressor<'static>);

struct ZstdDecoder(zstd::zstd_safe::DCtx<'static>);

impl std::fmt::Debug for ZstdEncoder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ZstdEncoder")
    }
}

impl std::fmt::Debug for ZstdDecoder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ZstdDecoder")
    }
}

impl PageCodec for ZstdLevel1Codec {
    fn key(&self) -> PageCodecKey {
        PageCodecKey::zstd_level1()
    }

    fn name(&self) -> &'static str {
        "zstd_level1"
    }

    fn maximum_encoded_bytes(&self, decoded_bytes: usize) -> Result<usize> {
        Ok(zstd::zstd_safe::compress_bound(decoded_bytes))
    }

    fn encoder_session_memory_bound(&self, maximum_decoded_bytes: usize) -> Result<usize> {
        session_bound(8 * 1024 * 1024, 4, maximum_decoded_bytes)
    }

    fn decoder_session_memory_bound(&self, maximum_decoded_bytes: usize) -> Result<usize> {
        session_bound(4 * 1024 * 1024, 2, maximum_decoded_bytes)
    }

    fn encoder(&self) -> Result<Box<dyn PageCodecEncoder>> {
        zstd::bulk::Compressor::new(1)
            .map(|value| Box::new(ZstdEncoder(value)) as Box<dyn PageCodecEncoder>)
            .map_err(codec_error)
    }

    fn decoder(&self) -> Result<Box<dyn PageCodecDecoder>> {
        zstd::zstd_safe::DCtx::try_create()
            .map(|value| Box::new(ZstdDecoder(value)) as Box<dyn PageCodecDecoder>)
            .ok_or_else(|| invalid("zstd decoder context allocation failed"))
    }
}

impl PageCodecEncoder for ZstdEncoder {
    fn encode_into(&mut self, decoded: &[u8], encoded: &mut Vec<u8>) -> Result<()> {
        self.0
            .compress_to_buffer(decoded, encoded)
            .map(|_| ())
            .map_err(codec_error)
    }

    fn retained_memory_bytes(&mut self) -> usize {
        self.0.context_mut().sizeof()
    }
}

impl PageCodecDecoder for ZstdDecoder {
    fn decode_into(&mut self, encoded: &[u8], _: usize, decoded: &mut Vec<u8>) -> Result<()> {
        self.0
            .decompress(decoded, encoded)
            .map(|_| ())
            .map_err(codec_code_error)
    }

    fn retained_memory_bytes(&mut self) -> usize {
        self.0.sizeof()
    }
}

fn session_bound(base: usize, multiplier: usize, decoded_bytes: usize) -> Result<usize> {
    decoded_bytes
        .checked_mul(multiplier)
        .and_then(|bytes| bytes.checked_add(base))
        .filter(|bytes| *bytes <= isize::MAX as usize)
        .ok_or_else(|| invalid("page codec session-memory bound overflows"))
}

fn codec_error(error: std::io::Error) -> StableError {
    StableError::new("PAGE_CODEC_FAILURE", error.to_string())
}

fn codec_code_error(error: usize) -> StableError {
    StableError::new("PAGE_CODEC_FAILURE", zstd::zstd_safe::get_error_name(error))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builtins_round_trip_boundaries() {
        for codec in [
            &RawCodec as &dyn PageCodec,
            &ZstdLevel1Codec as &dyn PageCodec,
            &crate::lz4_fast::Lz4FastCodec as &dyn PageCodec,
        ] {
            let mut encoder = codec.encoder().unwrap();
            let mut decoder = codec.decoder().unwrap();
            for size in [0, 1, 7, 8, 127, 128, 32 * 1024, 64 * 1024] {
                let input: Vec<_> = (0..size).map(|index| (index % 251) as u8).collect();
                let mut encoded = Vec::with_capacity(codec.maximum_encoded_bytes(size).unwrap());
                encoder.encode_into(&input, &mut encoded).unwrap();
                assert!(encoded.len() <= codec.maximum_encoded_bytes(size).unwrap());
                assert!(
                    encoder.retained_memory_bytes()
                        <= codec.encoder_session_memory_bound(size).unwrap()
                );
                let mut decoded = Vec::with_capacity(size);
                decoder.decode_into(&encoded, size, &mut decoded).unwrap();
                assert_eq!(decoded, input);
                assert!(
                    decoder.retained_memory_bytes()
                        <= codec.decoder_session_memory_bound(size).unwrap()
                );
            }
        }
    }
}
